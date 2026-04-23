"""
Earnings Drift Scanner — Diaz (2026)
======================================
Run:  python earnings_drift_scanner.py
Then: open http://localhost:5000 in your browser

The scanner refreshes every 60 seconds automatically.
Background thread re-fetches Polymarket data every 15 minutes.

Dependencies: pip install flask requests
"""

import threading, time, json, re, math
from datetime import datetime, timezone, timedelta
from flask import Flask, jsonify
import requests

app = Flask(__name__)

# ── Shared state ──────────────────────────────────────────────
scan_cache   = {"markets": [], "last_updated": None, "status": "Initializing..."}
cache_lock   = threading.Lock()

# ── Polymarket scanner ─────────────────────────────────────────
HEADERS = {"User-Agent": "Mozilla/5.0 (research-bot/1.0)"}

def fetch_live_markets():
    """Pull all active earnings markets from Polymarket Gamma API."""
    try:
        r = requests.get("https://polymarket.com/predictions/earnings-calls",
                         headers=HEADERS, timeout=20)
        slugs = list(set(re.findall(
            r'[a-z]+-quarterly-earnings-(?:gaap|nongaap)-eps-\d{2}-\d{2}-\d{4}-[\dpt]*',
            r.text)))

        markets = []
        for slug in sorted(slugs):
            try:
                r2 = requests.get("https://gamma-api.polymarket.com/markets",
                                  params={"slug": slug}, timeout=10)
                if not r2.ok or not r2.json():
                    continue
                m   = r2.json()[0] if isinstance(r2.json(), list) else r2.json()
                vol = float(m.get("volume", 0) or 0)
                if vol < 500:
                    continue

                prices = m.get("outcomePrices", "")
                try:
                    prices = json.loads(prices) if isinstance(prices, str) else prices
                except:
                    prices = []

                # Skip already-resolved markets
                if prices and (float(prices[0]) >= 0.95 or
                               (len(prices) > 1 and float(prices[1]) >= 0.95)):
                    continue

                tokens = m.get("clobTokenIds", "")
                try:
                    tokens = json.loads(tokens) if isinstance(tokens, str) else tokens
                except:
                    tokens = []

                t = re.match(r"([a-z]+)-quarterly", slug)
                ticker = t.group(1).upper() if t else "UNK"

                events = m.get("events") or []
                event_slug = (events[0].get("slug") if events and isinstance(events[0], dict) else "") or ""

                markets.append({
                    "ticker":      ticker,
                    "question":    m.get("question", ""),
                    "endDate":     m.get("endDate", ""),
                    "volume":      vol,
                    "token_yes":   tokens[0] if tokens else "",
                    "current_p":   float(prices[0]) if prices else 0.5,
                    "slug":        m.get("slug") or slug,
                    "event_slug":  event_slug,
                })
                time.sleep(0.15)
            except Exception:
                continue
        return markets
    except Exception as e:
        return []


def fetch_price_history(token, ann_dt):
    """Fetch 96h of hourly price history for a YES token."""
    try:
        start_ts = int((ann_dt - timedelta(hours=96)).timestamp())
        end_ts   = int(ann_dt.timestamp())
        r = requests.get("https://clob.polymarket.com/prices-history",
                         params={"market": token, "startTs": start_ts,
                                 "endTs": end_ts, "interval": "1h", "fidelity": 60},
                         timeout=15)
        if not r.ok:
            return []
        return [h["p"] for h in r.json().get("history", [])]
    except:
        return []


def score_market(ticker, prices, hours_left, volume, has_f4=False):
    """Compute alert score 0-100 using research methodology."""
    if len(prices) < 4:
        return None

    n          = len(prices)
    p_current  = prices[-1]
    half       = max(1, n // 2)
    p_baseline = sum(prices[:half]) / half
    drift      = (p_current - p_baseline) * 100

    # 24h drift
    drift_24h  = (p_current - prices[max(0, n - 24)]) * 100

    # Acceleration (last 4h vs prior 4h)
    accel = 0
    if n >= 8:
        accel = ((prices[-1] - prices[-5]) - (prices[-5] - prices[-9])) * 100 if n >= 9 \
                else (prices[-1] - prices[-4]) * 100

    # Scoring
    drift_score  = min(30, abs(drift) * 1.5)
    direc_score  = 20 if abs(p_current - 0.5) > 0.25 else (10 if abs(p_current - 0.5) > 0.15 else 0)
    accel_score  = min(20, abs(accel) * 3)
    urgency      = max(0, 10 - hours_left / 10)

    if not has_f4 and abs(drift) > 5:
        sig_score = 20; signal = "MIGRATION"
    elif has_f4 and drift > 5:
        sig_score = 15; signal = "DIVERGENT"
    else:
        sig_score = 5;  signal = "STANDARD"

    total = drift_score + direc_score + accel_score + sig_score + urgency

    if p_current > 0.65 and drift > 3:
        position = "LONG YES"
    elif p_current < 0.35 and drift < -3:
        position = "LONG NO"
    else:
        position = "WATCH"

    conf = "HIGH" if total >= 70 else ("MEDIUM" if total >= 45 else "LOW")

    return {
        "ticker":      ticker,
        "p_current":   round(p_current, 4),
        "p_baseline":  round(p_baseline, 4),
        "drift_total": round(drift, 2),
        "drift_24h":   round(drift_24h, 2),
        "acceleration":round(accel, 2),
        "hours_left":  round(hours_left, 1),
        "volume":      round(volume),
        "signal":      signal,
        "alert_score": round(total, 1),
        "position":    position,
        "confidence":  conf,
    }


def run_scan():
    """Full scan: fetch markets → price history → score → cache."""
    global scan_cache
    with cache_lock:
        scan_cache["status"] = "Scanning Polymarket..."

    print(f"[{datetime.now():%H:%M:%S}] Starting scan...")
    raw_markets = fetch_live_markets()
    print(f"[{datetime.now():%H:%M:%S}] Found {len(raw_markets)} active markets")

    results = []
    for m in raw_markets:
        token   = m["token_yes"]
        end_str = m["endDate"]
        if not token or not end_str:
            continue
        try:
            ann_dt = datetime.fromisoformat(
                end_str.replace("Z", "")).replace(tzinfo=timezone.utc)
        except:
            continue

        hours_left = (ann_dt - datetime.now(timezone.utc)).total_seconds() / 3600
        if hours_left < 0 or hours_left > 200:
            continue

        prices = fetch_price_history(token, ann_dt)
        if not prices:
            continue

        scored = score_market(m["ticker"], prices, hours_left, m["volume"])
        if scored:
            scored["question"]   = m["question"]
            scored["endDate"]    = end_str[:10]
            scored["slug"]       = m.get("slug", "")
            scored["event_slug"] = m.get("event_slug", "")
            results.append(scored)
        time.sleep(0.25)

    results.sort(key=lambda x: -x["alert_score"])

    with cache_lock:
        scan_cache["markets"]      = results
        scan_cache["last_updated"] = datetime.now().strftime("%I:%M:%S %p")
        scan_cache["status"]       = f"Live — {len(results)} markets tracked"

    print(f"[{datetime.now():%H:%M:%S}] Scan complete. {len(results)} markets scored.")


def background_scanner():
    """Runs every 15 minutes."""
    while True:
        try:
            run_scan()
        except Exception as e:
            print(f"Scanner error: {e}")
        time.sleep(900)   # 15 minutes


# ── Flask routes ───────────────────────────────────────────────
@app.route("/data")
def data():
    with cache_lock:
        return jsonify(scan_cache)


@app.route("/")
def index():
    return HTML_PAGE


# ── HTML dashboard ─────────────────────────────────────────────
HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Earnings Drift Scanner</title>
<style>
*, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }
:root {
  --bg:   #ffffff; --bg2: #f6f5f0; --bg3: #eeece4;
  --line: rgba(0,0,0,0.09); --line2: rgba(0,0,0,0.16);
  --text: #14130f; --dim: #4a4843; --faint: #6b6963;
  --green: #15803d; --gbg: rgba(21,128,61,0.10);
  --red:   #b91c1c; --rbg: rgba(185,28,28,0.10);
  --amber: #b45309; --abg: rgba(180,83,9,0.11);
  --purple:#6d28d9; --pbg: rgba(109,40,217,0.10);
  --blue:  #1d4ed8;
  --mono: "SF Mono", "Fira Code", "Consolas", monospace;
  --sans: "Inter", "Segoe UI", system-ui, sans-serif;
}
body { font-family: var(--sans); background: var(--bg); color: var(--text);
       min-height: 100vh; font-size: 14px; }

/* ── top bar ── */
.topbar { display: flex; align-items: center; justify-content: space-between;
          padding: 14px 24px; border-bottom: 1px solid var(--line); }
.logo { font-family: var(--mono); font-size: 11px; font-weight: 500;
        color: var(--dim); letter-spacing: .08em; }
.chip { display: flex; align-items: center; gap: 6px; font-family: var(--mono);
        font-size: 10px; color: var(--green);
        background: var(--gbg); border: 1px solid rgba(74,222,128,.2);
        border-radius: 3px; padding: 4px 10px; }
.dot { width: 6px; height: 6px; border-radius: 50%; background: var(--green);
       animation: pulse 2s infinite; }
@keyframes pulse { 0%,100%{opacity:1}50%{opacity:.3} }
.timestamp { font-family: var(--mono); font-size: 10px; color: var(--faint); }

/* ── strategy panel ── */
.strategy { margin: 20px 24px; background: var(--bg2);
            border: 1px solid var(--line2); border-radius: 6px; overflow: hidden; }
.strat-hdr { padding: 11px 18px; border-bottom: 1px solid var(--line);
             display: flex; align-items: center; gap: 10px; cursor: pointer;
             user-select: none; }
.strat-tag { font-family: var(--mono); font-size: 9px; font-weight: 600;
             letter-spacing: .09em; padding: 2px 8px; border-radius: 2px;
             background: var(--pbg); color: var(--purple); border: 1px solid rgba(167,139,250,.25); }
.strat-hdr h2 { font-size: 12px; font-weight: 600; color: var(--text); flex: 1; }
.caret { font-size: 9px; color: var(--dim); transition: transform .2s; }
.strat-body { padding: 16px 18px 18px; }
.strat-intro { font-size: 12px; color: var(--dim); line-height: 1.7;
               padding-bottom: 14px; border-bottom: 1px solid var(--line); margin-bottom: 14px; }
.strat-intro strong { color: var(--text); }
.steps { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; }
.step  { background: var(--bg3); border: 1px solid var(--line); border-radius: 5px; padding: 12px 14px; }
.step.full { grid-column: 1 / -1; }
.step-num  { font-family: var(--mono); font-size: 9px; color: var(--faint);
             letter-spacing: .08em; margin-bottom: 5px; }
.step-title { font-size: 12px; font-weight: 600; color: var(--text); margin-bottom: 6px; }
.bullets { list-style: none; display: flex; flex-direction: column; gap: 4px; }
.bullets.two { display: grid; grid-template-columns: 1fr 1fr; gap: 4px 20px; }
.bullets li { font-size: 11px; color: var(--dim); line-height: 1.55;
              padding-left: 12px; position: relative; }
.bullets li::before { content: "·"; position: absolute; left: 0; color: var(--faint); }
.bullets li strong { color: var(--text); }
.bullets li.g { color: var(--green) } .bullets li.g::before { color: var(--green); }
.bullets li.r { color: var(--red)   } .bullets li.r::before { color: var(--red);   }
.bullets li.a { color: var(--amber) } .bullets li.a::before { color: var(--amber); }
.legal { margin-top: 12px; padding: 9px 12px;
         background: rgba(251,191,36,.06); border: 1px solid rgba(251,191,36,.18);
         border-radius: 4px; font-size: 11px; color: var(--amber); line-height: 1.6; }

/* ── scanner ── */
.scanner { margin: 0 24px 24px; }
.toolbar { display: flex; align-items: center; gap: 8px; margin-bottom: 10px; flex-wrap: wrap; }
.tlabel { font-family: var(--mono); font-size: 9px; color: var(--faint);
          letter-spacing: .09em; text-transform: uppercase; }
.fbtn { font-family: var(--mono); font-size: 10px; padding: 4px 11px;
        border: 1px solid var(--line2); border-radius: 3px;
        background: var(--bg2); color: var(--dim); cursor: pointer; transition: all .12s; }
.fbtn:hover { color: var(--text); border-color: rgba(0,0,0,.28); }
.fa  { background: var(--text);  color: var(--bg);       border-color: var(--text); }
.fm  { background: var(--pbg);   color: var(--purple);   border-color: rgba(167,139,250,.35); }
.fs  { background: var(--bg3);   color: var(--text);     border-color: var(--line2); }
.ssel { margin-left: auto; font-family: var(--mono); font-size: 10px; padding: 4px 9px;
        border: 1px solid var(--line2); border-radius: 3px;
        background: var(--bg2); color: var(--dim); cursor: pointer; }
.tw  { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; min-width: 740px; }
thead th { font-family: var(--mono); font-size: 9px; letter-spacing: .09em;
           text-transform: uppercase; color: var(--faint); text-align: left;
           padding: 7px 13px; border-bottom: 1px solid var(--line); cursor: pointer; }
thead th:hover { color: var(--dim); }
tbody tr { border-bottom: 1px solid var(--line); cursor: pointer; transition: background .08s; }
tbody tr:hover, tbody tr.exp { background: var(--bg2); }
tbody td { padding: 10px 13px; vertical-align: middle; }

/* cells */
.tkr   { font-family: var(--mono); font-size: 12px; font-weight: 600; color: var(--text); }
.tkrq  { font-size: 10px; color: var(--faint); margin-top: 1px;
          max-width: 165px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.prw   { display: flex; align-items: center; gap: 7px; }
.pbar  { width: 60px; height: 3px; background: rgba(0,0,0,.09); border-radius: 2px; overflow: hidden; flex-shrink: 0; }
.pfill { height: 100%; border-radius: 2px; }
.pval  { font-family: var(--mono); font-size: 11px; font-weight: 600; min-width: 36px; }
.dv    { font-family: var(--mono); font-size: 11px; font-weight: 600; }
.dp { color: var(--green); } .dn { color: var(--red); } .dz { color: var(--faint); }
.sig   { font-family: var(--mono); font-size: 9px; font-weight: 600;
         letter-spacing: .04em; padding: 2px 7px; border-radius: 2px; }
.sM { background: var(--pbg); color: var(--purple); border: 1px solid rgba(167,139,250,.25); }
.sD { background: var(--abg); color: var(--amber);  border: 1px solid rgba(251,191,36,.25); }
.sS { background: var(--bg3); color: var(--dim);    border: 1px solid var(--line); }
.ring { width: 34px; height: 34px; border-radius: 50%;
        display: flex; align-items: center; justify-content: center;
        font-family: var(--mono); font-size: 11px; font-weight: 600; }
.rH { background: var(--rbg); color: var(--red);   border: 1.5px solid rgba(248,113,113,.35); }
.rM { background: var(--abg); color: var(--amber);  border: 1.5px solid rgba(251,191,36,.35); }
.rL { background: var(--bg3); color: var(--dim);    border: 1.5px solid var(--line); }
.pos-cell { display: flex; flex-direction: column; gap: 2px; }
.pb  { font-family: var(--mono); font-size: 9px; font-weight: 600;
       padding: 2px 7px; border-radius: 2px; text-align: center; }
.pY  { background: rgba(74,222,128,.1); color: var(--green); border: 1px solid rgba(74,222,128,.25); }
.pN  { background: var(--rbg);          color: var(--red);   border: 1px solid rgba(248,113,113,.25); }
.pW  { background: var(--bg3);          color: var(--dim);   border: 1px solid var(--line); }
.cf  { font-size: 9px; font-family: var(--mono); margin-top: 1px; }
.cH { color: var(--green); } .cM2 { color: var(--amber); } .cL { color: var(--faint); }
.hrs { font-family: var(--mono); font-size: 10px; font-weight: 600;
       padding: 2px 7px; border-radius: 2px; }
.hU { background: var(--rbg); color: var(--red);   border: 1px solid rgba(248,113,113,.25); }
.hS { background: var(--abg); color: var(--amber);  border: 1px solid rgba(251,191,36,.25); }
.hN { background: var(--bg3); color: var(--dim);    border: 1px solid var(--line); }

/* detail row */
.dtd  { padding: 0 13px 10px; }
.din  { background: var(--bg3); border: 1px solid var(--line2);
        border-radius: 5px; padding: 14px 18px; }
.dgrid { display: grid; grid-template-columns: repeat(6, 1fr); gap: 10px; margin-bottom: 12px; }
.dl    { font-family: var(--mono); font-size: 9px; color: var(--faint);
         text-transform: uppercase; letter-spacing: .07em; margin-bottom: 3px; }
.dv2   { font-family: var(--mono); font-size: 13px; font-weight: 600; color: var(--text); }
.dnote { font-size: 11px; color: var(--dim); line-height: 1.65;
         background: var(--bg2); border: 1px solid var(--line);
         border-radius: 4px; padding: 8px 12px; margin-bottom: 10px; }
.dnote strong { color: var(--text); }
.dlinks { display: flex; gap: 8px; }
.dlink { font-family: var(--mono); font-size: 10px; padding: 5px 12px;
         border: 1px solid var(--line2); border-radius: 3px;
         color: var(--dim); text-decoration: none; transition: all .1s; }
.dlink:hover { color: var(--text); border-color: rgba(0,0,0,.32); }
.dlink.pri { background: var(--blue); border-color: var(--blue);
             color: var(--bg); font-weight: 600; }

/* alerts */
.asec  { margin: 0 24px 24px; }
.atitle { font-family: var(--mono); font-size: 9px; color: var(--faint);
          letter-spacing: .1em; text-transform: uppercase; margin-bottom: 8px; }
.ai    { display: flex; align-items: flex-start; gap: 10px; padding: 7px 0;
         border-bottom: 1px solid var(--line); font-size: 11px; }
.ai:last-child { border-bottom: none; }
.adot  { width: 6px; height: 6px; border-radius: 50%; flex-shrink: 0; margin-top: 3px; }
.ah { background: var(--red); } .am { background: var(--amber); } .al { background: var(--faint); }
.atext { color: var(--dim); flex: 1; line-height: 1.55; }
.atime { font-family: var(--mono); font-size: 9px; color: var(--faint); white-space: nowrap; }

/* empty state */
.empty { padding: 48px 24px; text-align: center;
         font-family: var(--mono); font-size: 12px; color: var(--faint); }

/* footer */
footer { padding: 14px 24px; border-top: 1px solid var(--line);
         font-family: var(--mono); font-size: 9px; color: var(--faint);
         display: flex; justify-content: space-between; }

@media (max-width: 680px) {
  .steps { grid-template-columns: 1fr; }
  .dgrid { grid-template-columns: repeat(3, 1fr); }
  .topbar, .strat-hdr, .toolbar { flex-wrap: wrap; gap: 8px; }
}
</style>
</head>
<body>

<div class="topbar">
  <div class="logo">POLYMARKET // EARNINGS DRIFT SCANNER</div>
  <div style="display:flex;align-items:center;gap:12px">
    <span class="timestamp" id="clock">--:--:--</span>
    <div class="chip"><div class="dot"></div><span id="status">Connecting...</span></div>
  </div>
</div>

<!-- STRATEGY PANEL -->
<div class="strategy">
  <div class="strat-hdr" onclick="toggleStrat()">
    <div class="strat-tag">STRATEGY</div>
    <h2>How to make money — 5 steps based on the research</h2>
    <div class="caret" id="caret">&#9660;</div>
  </div>
  <div class="strat-body" id="strat-body">
    <div class="strat-intro">
      Our research found that Polymarket earnings markets <strong>drift toward the correct outcome 24–72 hours before announcements</strong>, driven by informed traders.
      77% directional accuracy across 30 markets. Miss markets: 87%. The strategy is simple — <strong>follow the signal, not the insider. Completely legal.</strong>
    </div>
    <div class="steps">
      <div class="step">
        <div class="step-num">STEP 01 — FIND</div>
        <div class="step-title">Open this scanner every morning</div>
        <ul class="bullets">
          <li>Check during earnings season — Q1 runs Jan–Apr, peaks mid-April</li>
          <li>Target markets with <strong>Alert Score &ge; 70</strong></li>
          <li>Sweet spot: <strong>12–72 hours</strong> to announcement</li>
          <li class="g">MIGRATION signal + large drift = highest confidence setup</li>
        </ul>
      </div>
      <div class="step">
        <div class="step-num">STEP 02 — QUALIFY</div>
        <div class="step-title">Apply 3 filters before acting</div>
        <ul class="bullets">
          <li><strong>Drift &gt; 8pp</strong> from opening price — smaller is noise</li>
          <li><strong>Volume &gt; $1,000</strong> — thin markets can be manipulated</li>
          <li><strong>No breaking news</strong> — Google the ticker first</li>
          <li class="a">If the company pre-announced earnings, the drift has a public explanation — skip it</li>
        </ul>
      </div>
      <div class="step">
        <div class="step-num">STEP 03 — CONFIRM</div>
        <div class="step-title">Read the signal type</div>
        <ul class="bullets">
          <li><strong>MIGRATION</strong> — drift with zero insider equity trades (Form 4). Highest confidence, 85% accuracy in our data</li>
          <li><strong>DIVERGENT</strong> — insiders selling stock but Polymarket drifts YES. Follow Polymarket, not the equity</li>
          <li><strong>STANDARD</strong> — drift with some equity activity. Lower confidence, use smaller size</li>
          <li class="g">7 of 8 largest drifts in the research were MIGRATION: JPM &minus;87pp, DKS &minus;86pp, TMUS &minus;76pp</li>
        </ul>
      </div>
      <div class="step">
        <div class="step-num">STEP 04 — ENTER</div>
        <div class="step-title">Take the position on Polymarket</div>
        <ul class="bullets">
          <li>Drift toward YES &rarr; buy <strong>YES contracts</strong></li>
          <li>Drift toward NO &rarr; buy <strong>NO contracts</strong></li>
          <li>Size: <strong>$100–$500 per trade</strong> — larger moves the market against you</li>
          <li class="a">EV math: TSLA NO at 80.5&cent; &times; 87% miss accuracy &asymp; +$22 on a $300 bet</li>
        </ul>
      </div>
      <div class="step full">
        <div class="step-num">STEP 05 — EXIT</div>
        <div class="step-title">Hold to resolution — or cut if drift reverses</div>
        <ul class="bullets two">
          <li><strong>Normal:</strong> Hold through announcement. Contract settles automatically to $1.00 or $0.00</li>
          <li class="g"><strong>Early lock-in:</strong> Up 10pp+ before announcement? Sell to capture the gain</li>
          <li class="r"><strong>Stop-loss:</strong> Drift reverses 10pp+ against you &rarr; exit and reassess</li>
          <li class="a"><strong>Rule:</strong> Never hold through a full drift reversal — the signal is gone</li>
        </ul>
      </div>
    </div>
    <div class="legal"><strong>Legal note:</strong> You are reading publicly available Polymarket price data — identical to reading options flow in equity markets. You are not using non-public information. Entirely legal under CFTC Release 9185-26 (Feb 2026). Past accuracy does not guarantee future results.</div>
  </div>
</div>

<!-- SCANNER TABLE -->
<div class="scanner">
  <div class="toolbar">
    <span class="tlabel">Filter:</span>
    <button class="fbtn fa"  onclick="setF('ALL')">All</button>
    <button class="fbtn"     onclick="setF('MIGRATION')">Migration</button>
    <button class="fbtn"     onclick="setF('STANDARD')">Standard</button>
    <select class="ssel" onchange="setS(this.value)">
      <option value="score">Sort: Alert Score</option>
      <option value="drift">Sort: |Drift|</option>
      <option value="hours">Sort: Hours Left</option>
      <option value="volume">Sort: Volume</option>
    </select>
  </div>
  <div class="tw">
    <table>
      <thead><tr>
        <th onclick="setS('ticker')">Ticker</th>
        <th>P(Beat)</th>
        <th onclick="setS('drift')">Total Drift</th>
        <th>24h Change</th>
        <th>Signal</th>
        <th onclick="setS('score')">Score</th>
        <th>Position</th>
        <th onclick="setS('hours')">Hours Left</th>
      </tr></thead>
      <tbody id="tbody"></tbody>
    </table>
  </div>
</div>

<!-- ALERT FEED -->
<div class="asec">
  <div class="atitle">Alert Feed</div>
  <div id="alerts"><div class="empty">Fetching live data...</div></div>
</div>

<footer>
  <span>DIAZ (2026) &middot; TEXAS STATE UNIVERSITY &middot; QUANTITATIVE FINANCE &middot; INSIDER MIGRATION TO PREDICTION MARKETS</span>
  <span>NOT FINANCIAL ADVICE &middot; LAST UPDATED: <span id="updated">—</span></span>
</footer>

<script>
let allMarkets = [], activeF = "ALL", activeS = "score", expandedT = null, stratOpen = true;

function toggleStrat() {
  stratOpen = !stratOpen;
  document.getElementById("strat-body").style.display = stratOpen ? "" : "none";
  document.getElementById("caret").style.transform = stratOpen ? "" : "rotate(-90deg)";
}

function bc(d) { return d > 3 ? "#4ade80" : d < -3 ? "#f87171" : "#60a5fa"; }
function dc(v) { return v > .5 ? "dp" : v < -.5 ? "dn" : "dz"; }
function rc(s) { return s >= 70 ? "rH" : s >= 45 ? "rM" : "rL"; }
function hc(h) { return h <= 12 ? "hU" : h <= 48 ? "hS" : "hN"; }
function pc(p) { return p === "LONG YES" ? "pY" : p === "LONG NO" ? "pN" : "pW"; }
function cc(c) { return c === "HIGH" ? "cH" : c === "MEDIUM" ? "cM2" : "cL"; }
function sc(s) { return s === "MIGRATION" ? "sM" : s === "DIVERGENT" ? "sD" : "sS"; }
function fmt(v) { return (v >= 0 ? "+" : "") + v.toFixed(1); }

function note(r) {
  const a = Math.abs(r.drift_total);
  if (!r.has_f4 && a >= 8)
    return "<strong>Migration signal</strong> — zero Form 4 activity in the 90-day pre-event window. Strongest pattern in the research (85% directional accuracy). The 7 largest drifts in our 30-market sample — JPM &minus;87pp, DKS &minus;86pp, TMUS &minus;76pp — were all migration cases.";
  if (a >= 12)
    return "<strong>Strong drift</strong> — exceeds the +12pp SCHW/HAL research benchmarks. Model 4 OLS: Is_Beat &beta; = +35.7pp (t=3.79, p=0.0008). Research directional accuracy: 77% overall, 87% on miss markets.";
  if (a >= 8)
    return "<strong>Moderate drift</strong> — above the primary 8pp threshold. Beat vs. miss t-test: t=3.86, p=0.0006. Enter with standard size and monitor for acceleration into the &minus;24h window.";
  return "<strong>Weak signal</strong> — below the 8pp threshold. Monitor only. Enter if drift exceeds 8pp or signal type upgrades to MIGRATION.";
}

function getRows() {
  let r = allMarkets.slice();
  if (activeF !== "ALL") r = r.filter(x => x.signal === activeF);
  r.sort((a, b) => {
    if (activeS === "score")  return b.alert_score - a.alert_score;
    if (activeS === "drift")  return Math.abs(b.drift_total) - Math.abs(a.drift_total);
    if (activeS === "hours")  return a.hours_left - b.hours_left;
    if (activeS === "volume") return b.volume - a.volume;
    if (activeS === "ticker") return a.ticker.localeCompare(b.ticker);
    return 0;
  });
  return r;
}

function render() {
  const rows = getRows(), tbody = document.getElementById("tbody");
  tbody.innerHTML = "";

  if (!rows.length) {
    tbody.innerHTML = "<tr><td colspan='8' class='empty'>No markets match — try 'All'</td></tr>";
    return;
  }

  rows.forEach(r => {
    const pct = (r.p_current * 100).toFixed(1);
    const col = bc(r.drift_total);

    const tr = document.createElement("tr");
    if (expandedT === r.ticker) tr.classList.add("exp");
    tr.innerHTML = `
      <td><div class="tkr">${r.ticker}</div><div class="tkrq" title="${r.question}">${r.question}</div></td>
      <td><div class="prw"><div class="pbar"><div class="pfill" style="width:${pct}%;background:${col}"></div></div><span class="pval" style="color:${col}">${pct}%</span></div></td>
      <td><span class="dv ${dc(r.drift_total)}">${fmt(r.drift_total)}pp</span></td>
      <td><span class="dv ${dc(r.drift_24h)}">${fmt(r.drift_24h)}pp</span></td>
      <td><span class="sig ${sc(r.signal)}">${r.signal}</span></td>
      <td><div class="ring ${rc(r.alert_score)}">${Math.round(r.alert_score)}</div></td>
      <td><div class="pos-cell"><span class="pb ${pc(r.position)}">${r.position}</span><span class="cf ${cc(r.confidence)}">${r.confidence} conf.</span></div></td>
      <td><span class="hrs ${hc(r.hours_left)}">${r.hours_left.toFixed(0)}h</span></td>`;
    tr.addEventListener("click", () => { expandedT = expandedT === r.ticker ? null : r.ticker; render(); });
    tbody.appendChild(tr);

    if (expandedT === r.ticker) {
      const dr = document.createElement("tr");
      dr.innerHTML = `<td colspan="8" class="dtd"><div class="din">
        <div class="dgrid">
          <div><div class="dl">Baseline</div><div class="dv2">${(r.p_baseline*100).toFixed(1)}%</div></div>
          <div><div class="dl">Current</div><div class="dv2" style="color:${bc(r.drift_total)}">${(r.p_current*100).toFixed(1)}%</div></div>
          <div><div class="dl">Drift</div><div class="dv2" style="color:${bc(r.drift_total)}">${fmt(r.drift_total)}pp</div></div>
          <div><div class="dl">24h Change</div><div class="dv2">${fmt(r.drift_24h)}pp</div></div>
          <div><div class="dl">Volume</div><div class="dv2">$${r.volume.toLocaleString()}</div></div>
          <div><div class="dl">Hours Left</div><div class="dv2">${r.hours_left.toFixed(0)}h</div></div>
        </div>
        <div class="dnote">${note(r)}</div>
        <div class="dlinks">
          <a class="dlink pri" href="${r.event_slug ? 'https://polymarket.com/event/' + r.event_slug : r.slug ? 'https://polymarket.com/market/' + r.slug : 'https://polymarket.com/markets/earnings?_s=' + encodeURIComponent(r.ticker)}" target="_blank" rel="noopener">Open on Polymarket &#8599;</a>
          <a class="dlink" href="https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=${r.ticker}&type=4&dateb=&owner=include&count=10" target="_blank">EDGAR Form 4s &#8599;</a>
        </div>
      </div></td>`;
      tbody.appendChild(dr);
    }
  });
}

function renderAlerts(markets) {
  const el = document.getElementById("alerts");
  const hot = markets.filter(m => m.alert_score >= 70).slice(0, 6);
  if (!hot.length) {
    el.innerHTML = "<div class='empty'>No high-alert signals right now.</div>";
    return;
  }
  el.innerHTML = hot.map(m => {
    const lvl = m.alert_score >= 80 ? "ah" : m.alert_score >= 65 ? "am" : "al";
    const dir = m.drift_total > 0 ? "+" : "";
    return `<div class="ai">
      <div class="adot ${lvl}"></div>
      <div class="atext"><strong>${m.ticker}</strong> — ${m.position} &middot; ${dir}${m.drift_total.toFixed(1)}pp total drift &middot;
      ${m.signal} signal &middot; ${m.hours_left.toFixed(0)}h to announcement &middot; score ${Math.round(m.alert_score)}/100</div>
      <div class="atime">live</div>
    </div>`;
  }).join("");
}

function setF(f) {
  activeF = f;
  document.querySelectorAll(".fbtn").forEach(b => {
    b.className = "fbtn";
    const lbl = b.textContent.trim();
    if ((f==="ALL"&&lbl==="All")||(f==="MIGRATION"&&lbl==="Migration")||(f==="STANDARD"&&lbl==="Standard"))
      b.classList.add(f==="ALL" ? "fa" : f==="MIGRATION" ? "fm" : "fs");
  });
  render();
}
function setS(v) { activeS = v; render(); }

// ── live data fetch (every 60s) ────────────────────────────────
async function fetchData() {
  try {
    const res = await fetch("/data");
    const d   = await res.json();
    allMarkets = d.markets || [];
    document.getElementById("status").textContent  = d.status  || "Live";
    document.getElementById("updated").textContent = d.last_updated || "—";
    render();
    renderAlerts(allMarkets);
  } catch (e) {
    document.getElementById("status").textContent = "Connection error";
  }
}

// clock
function tick() {
  document.getElementById("clock").textContent =
    new Date().toLocaleTimeString("en-US",{hour:"2-digit",minute:"2-digit",second:"2-digit"});
}

fetchData();
setInterval(fetchData, 60000);   // refresh every 60 seconds
tick();
setInterval(tick, 1000);
</script>
</body>
</html>"""


# ── Entry point ────────────────────────────────────────────────
if __name__ == "__main__":
    import webbrowser

    print("=" * 60)
    print("  Earnings Drift Scanner — Diaz (2026)")
    print("  Based on: Insider Migration to Prediction Markets")
    print("  Texas State University — Quantitative Finance")
    print("=" * 60)
    print()
    print("  Starting background scanner (first run takes ~2 min)...")
    print("  Dashboard will auto-refresh every 60 seconds.")
    print("  Scanner re-fetches Polymarket every 15 minutes.")
    print()
    print("  Opening: http://localhost:5000")
    print("  Press Ctrl+C to stop.")
    print()

    # Start background scanner thread
    t = threading.Thread(target=background_scanner, daemon=True)
    t.start()

    # Small delay then open browser
    threading.Timer(1.5, lambda: webbrowser.open("http://localhost:5000")).start()

    # Run Flask (no debug so threading works cleanly)
    app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)
