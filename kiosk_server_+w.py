# Gevent monkey-patch — MUST be first import so all blocking I/O becomes cooperative
# Installed via: pip3 install gevent   (no-op if not installed)
try:
    from gevent import monkey as _monkey; _monkey.patch_all()
except ImportError:
    pass  # Fallback: Flask dev server (no gevent)

from flask import Flask, request, jsonify, Response, render_template_string
import json, queue, threading, time, requests

app = Flask(__name__, static_folder='.', static_url_path='/assets')
clients = []
clients_lock = threading.Lock()
ASP_NET_SSE = "http://192.168.1.100:5050/api/events/stream"
TICKET_CONFIG_URL = "http://192.168.1.100:5050/api/TicketConfig/dict"

ticket_config_cache = {
    "ParkingName": "SPAZE PARKING",
    "CenterText": "WELCOME"
}

cached_available_slots = {"available": 100, "capacity": 100}
cached_parking_actions = []            # In-memory cache — updated every 20 s by background thread
cached_parking_actions_lock = threading.Lock()
device_serial_no = "2043A814964F"  # Default to entry gate serial

def init_device_serial():
    global device_serial_no
    for _ in range(5):
        try:
            r = requests.get("http://192.168.1.100:5050/api/ParkingAction/device/1", timeout=5)
            if r.ok:
                actions = r.json()
                for a in actions:
                    s_no = a.get("SerialNo") or a.get("serialNo")
                    if s_no:
                        device_serial_no = s_no
                        print(f"[device] Detected serial number: {device_serial_no}")
                        return
        except Exception as ex:
            print(f"[device] Failed to detect serial number: {ex}")
        time.sleep(2)

KIOSK_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>SPAZE Parking System</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet" media="print" onload="this.media='all'">
<style>
*{margin:0;padding:0;box-sizing:border-box;-webkit-tap-highlight-color:transparent;}
html,body{width:100%;height:100%;overflow:hidden;background:#0a0f1c;font-family:'Inter',sans-serif;cursor:none !important;}
body{display:flex;flex-direction:column;width:100vw;height:100vh;}
.mono{font-family:'JetBrains Mono',monospace;}

/* --- COMPACT TOPBAR (~60px) --- */
.topbar{background:#0c1424;border-bottom:1px solid #1c2740;padding:10px 24px;display:flex;align-items:center;justify-content:space-between;flex-shrink:0;gap:16px;}
.logo-wrap{display:flex;align-items:center;gap:12px;flex-shrink:0;}
.logo-icon{width:40px;height:40px;border-radius:10px;flex-shrink:0;background:transparent;display:flex;align-items:center;justify-content:center;}
.logo-icon svg{width:36px;height:36px;}
.logo-title{font-size:22px;font-weight:800;color:#f1f5f9;letter-spacing:-.3px;white-space:nowrap;}
.logo-title span{color:#60a5fa;}
.logo-sub{display:flex;align-items:center;gap:6px;margin-top:2px;}
.logo-sub-dot{width:4px;height:4px;border-radius:50%;background:#3b82f6;}
.logo-sub-txt{font-size:10px;color:#5b6b8c;letter-spacing:1.5px;text-transform:uppercase;font-weight:700;}

.topbar-right{display:flex;align-items:center;gap:16px;flex-shrink:0;}
.status-pill{display:flex;align-items:center;gap:6px;border-radius:16px;padding:5px 12px;font-size:10px;font-weight:700;letter-spacing:1px;white-space:nowrap;}
.status-pill.online{background:rgba(34,197,94,.1);border:1px solid rgba(34,197,94,.35);color:#4ade80;}
.status-pill.offline{background:rgba(239,68,68,.1);border:1px solid rgba(239,68,68,.35);color:#f87171;}
.status-dot{width:6px;height:6px;border-radius:50%;flex-shrink:0;}
.status-pill.online .status-dot{background:#22c55e;animation:blink 2s infinite;}
.status-pill.offline .status-dot{background:#ef4444;}
@keyframes blink{0%,100%{opacity:1;}50%{opacity:.35;}}

.top-datetime{display:flex;flex-direction:column;align-items:flex-end;gap:1px;}
.top-clock{font-size:20px;font-weight:700;color:#f1f5f9;font-variant-numeric:tabular-nums;line-height:1;}
.top-clock.mono{letter-spacing:.5px;}
.top-date{font-size:10px;color:#5b6b8c;font-weight:600;margin-top:2px;}

/* --- MAIN BODY (~380px) --- */
.body{display:flex;flex:1;min-height:0;overflow:hidden;background:#0a0f1c;}

/* SIDEBAR (280px wide) */

/* HERO PANEL */
.hero-panel{flex:1;min-width:0;border-left:1px solid #1c2740;display:flex;flex-direction:column;align-items:center;padding:14px 20px;gap:12px;overflow:hidden;position:relative;z-index:1;}
.hero-slideshow{position:absolute;top:0;left:0;right:0;bottom:0;z-index:-2;background-size:cover;background-position:center;transition:opacity 2s ease-in-out;}
.hero-overlay{position:absolute;top:0;left:0;right:0;bottom:0;z-index:-1;background:rgba(10,15,28,0.65);}

.slots-card{background:#101b30;border:1px solid #1f2c47;border-radius:12px;padding:10px;flex:1;display:flex;flex-direction:column;justify-content:center;margin-bottom:24px;}
.slots-hero{display:flex;flex-direction:column;align-items:center;gap:4px;position:relative;}
.slots-label{font-size:16px;font-weight:800;letter-spacing:1px;color:#f1f5f9;text-transform:uppercase;margin-bottom:8px;}
.slots-number{font-size:72px;font-weight:900;line-height:1;color:#4ade80;font-variant-numeric:tabular-nums;letter-spacing:-2px;}
.slots-number.low{color:#fbbf24;}
.slots-number.full{color:#f87171;}

/* ── TAP CARD ── */
.tap-card{background:transparent;border:none;border-radius:14px;padding:24px 16px;text-align:center;display:flex;flex-direction:column;align-items:center;gap:12px;justify-content:center;flex:1;min-height:0;position:relative;overflow:hidden;}
.tap-ring{width:54px;height:54px;border-radius:50%;border:2px solid #3b82f6;background:rgba(59,130,246,.1);display:flex;align-items:center;justify-content:center;flex-shrink:0;}
.tap-ring i{font-size:24px;color:#60a5fa;}
.tap-title{font-size:14px;font-weight:700;color:#f1f5f9;}
.tap-sub{font-size:10px;color:#7e8fb3;font-weight:500;line-height:1.4;}
.tap-pulse{width:100%;max-width:140px;height:3px;background:#1c2740;border-radius:2px;overflow:hidden;}
.tap-pulse-inner{height:100%;background:#3b82f6;border-radius:2px;animation:scan 2s ease-in-out infinite;}
@keyframes scan{0%{width:0;margin-left:0;}50%{width:100%;margin-left:0;}51%{width:0;margin-left:100%;}100%{width:0;margin-left:100%;}}

/* ── CARD SUCCESS STATE ── */
.tap-card.success .tap-ring{border-color:#22c55e;background:rgba(34,197,94,.15);}
.tap-card.success .tap-ring i{color:#4ade80;}
.tap-card.success .tap-title{color:#4ade80;}

/* ── CARD INFO BOX (shown on tap) ── */
.card-info{
  position:absolute;top:0;left:0;right:0;bottom:0;
  background:transparent;
  border-radius:14px;
  display:flex;flex-direction:column;align-items:center;justify-content:center;
  gap:8px;padding:14px;
  opacity:0;pointer-events:none;
  transition:opacity 0.15s ease-out;
  z-index:10;
}
.card-info.show{opacity:1;}
.card-check{width:46px;height:46px;border-radius:50%;background:rgba(34,197,94,.18);border:2px solid #22c55e;display:flex;align-items:center;justify-content:center;}
.card-check i{font-size:22px;color:#4ade80;}
.card-name{font-size:15px;font-weight:800;color:#f1f5f9;text-align:center;}
.card-plate{font-size:12px;font-weight:700;color:#60a5fa;letter-spacing:1px;background:#0d1e38;border:1px solid #2d4a7a;border-radius:6px;padding:3px 10px;}
.card-no{font-size:9px;color:#5b6b8c;font-family:'JetBrains Mono',monospace;}

/* ── PRINT STATE ── */
.tap-card.printing .tap-ring{border-color:#fbbf24;background:rgba(251,191,36,.12);}
.tap-card.printing .tap-ring i{color:#fbbf24;}
.tap-card.printing .tap-title{color:#fbbf24;}

/* ── ERROR STATE (unregistered) ── */
.tap-card.error .tap-ring{border-color:#ef4444;background:rgba(239,68,68,.12);}
.tap-card.error .tap-ring i{color:#f87171;}
.tap-card.error .tap-title{color:#f87171;}
.card-info.error .card-check{background:rgba(239,68,68,.18);border-color:#ef4444;}
.card-info.error .card-check i{color:#f87171;}
.card-info.error .card-name{color:#fca5a5;}
.card-info.error .card-plate{color:#f87171;border-color:#7f1d1d;background:#1a0808;}

/* ── EXPIRED STATE ── */
.tap-card.expired .tap-ring{border-color:#f59e0b;background:rgba(245,158,11,.12);}
.tap-card.expired .tap-ring i{color:#fbbf24;}
.tap-card.expired .tap-title{color:#fbbf24;}
.card-info.expired .card-check{background:rgba(245,158,11,.18);border-color:#f59e0b;}
.card-info.expired .card-check i{color:#fbbf24;}
.card-info.expired .card-name{color:#fde68a;}
.card-info.expired .card-plate{color:#fbbf24;border-color:#78350f;background:#1a1008;}

/* ── ALREADY PARKED STATE ── */
.tap-card.already-parked .tap-ring{border-color:#ef4444;background:rgba(239,68,68,.12);}
.tap-card.already-parked .tap-ring i{color:#f87171;}
.tap-card.already-parked .tap-title{color:#f87171;}
.card-info.already-parked .card-check{background:rgba(239,68,68,.18);border-color:#ef4444;}
.card-info.already-parked .card-check i{color:#f87171;}
.card-info.already-parked .card-name{color:#fca5a5;}
.card-info.already-parked .card-plate{color:#f87171;border-color:#7f1d1d;background:#1a0808;}

/* Hide default base elements when overlay is active */
.tap-card.success .tap-ring, .tap-card.success .tap-title, .tap-card.success .tap-sub,
.tap-card.error .tap-ring, .tap-card.error .tap-title, .tap-card.error .tap-sub,
.tap-card.expired .tap-ring, .tap-card.expired .tap-title, .tap-card.expired .tap-sub,
.tap-card.already-parked .tap-ring, .tap-card.already-parked .tap-title, .tap-card.already-parked .tap-sub {
  opacity: 0;
  pointer-events: none;
}



.barrier-lbl{font-size:11px;font-weight:700;color:#7e8fb3;letter-spacing:2px;text-transform:uppercase;text-align:center;display:flex;align-items:center;gap:6px;}
.barrier-lbl i{font-size:13px;color:#3b82f6;}

.welcome-banner{width:100%;padding:30px 16px 10px;text-align:center;flex-shrink:0;opacity:1;overflow:hidden;transition:opacity .3s ease;max-width:800px;margin:0 auto;}
.welcome-banner.hidden{opacity:0;pointer-events:none;}
.welcome-banner-label{display:none;}
.welcome-banner-text{font-size:48px;font-weight:900;color:#ffffff;letter-spacing:2px;line-height:1.1;word-break:break-word;text-transform:uppercase;text-shadow:0px 4px 20px rgba(0,0,0,0.6);}

.barrier-stage{width:100%;flex:1;min-height:0;display:flex;align-items:flex-end;justify-content:center;}
.barrier-stage svg{width:100%;height:100%;overflow:visible;}
.hero-bottom{display:flex;align-items:center;justify-content:center;width:100%;flex-shrink:0;}

/* --- COMPACT FOOTER (~26px) --- */
.footer{background:#0c1424;border-top:1px solid #1c2740;padding:5px 20px;display:flex;align-items:center;justify-content:space-between;flex-shrink:0;}
.footer-txt{font-size:9px;color:#3d4d6e;font-family:'JetBrains Mono',monospace;font-weight:500;}
</style>
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/tabler-icons/3.1.0/iconfont/tabler-icons.min.css" media="print" onload="this.media='all'">
</head>
<body>

<div class="topbar">
  <div class="logo-wrap">
    <div class="logo-icon">
      <svg viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg">
        <polygon points="58,4 96,4 96,42 62,76 62,50 34,50" fill="#1a5276"/>
        <polygon points="42,96 4,96 4,58 38,24 38,50 66,50" fill="#5dade2"/>
      </svg>
    </div>
    <div>
      <div class="logo-title">SPAZE <span>Parking</span></div>
      <div class="logo-sub"><div class="logo-sub-dot"></div><div class="logo-sub-txt">Entry Gate 1</div></div>
    </div>
  </div>
  <div class="topbar-right">
    <div class="status-pill online" id="net-pill"><div class="status-dot"></div><span id="net-txt">ONLINE</span></div>
    <div class="top-datetime">
      <div class="top-clock mono" id="clk">--:--:--</div>
      <div class="top-date" id="dte">---</div>
    </div>
  </div>
</div>

<div class="body">

  <div class="hero-panel">
    <!-- slideshow bg -->
    <div id="bg1" class="hero-slideshow"></div>
    <div id="bg2" class="hero-slideshow"></div>
    <div class="hero-overlay"></div>

    <!-- print overlay -->
    <div class="print-overlay" id="print-overlay" style="position:absolute;inset:0;background:rgba(4,8,16,.92);display:none;align-items:center;justify-content:center;z-index:50;">
      <div style="background:#13213d;border:1px solid #2d4a7a;border-radius:20px;padding:36px 44px;display:flex;flex-direction:column;align-items:center;gap:18px;min-width:280px;text-align:center;">
        <div id="print-icon-wrap" style="width:80px;height:80px;border-radius:50%;background:rgba(251,191,36,.12);border:2px solid rgba(251,191,36,.4);display:flex;align-items:center;justify-content:center;transition:all 0.4s ease;">
          <i class="ti ti-printer" id="print-icon" style="font-size:36px;color:#fbbf24;"></i>
        </div>
        <div id="print-title" style="font-size:18px;font-weight:800;color:#f1f5f9;">Printing ticket...</div>
        <div id="print-sub" style="font-size:12px;color:#7e8fb3;font-weight:600;">Please wait</div>
        <div id="print-led" style="width:10px;height:10px;border-radius:50%;background:#fbbf24;animation:blink 1s infinite;"></div>
        <!-- waiting state (hidden until printing done) -->
        <div id="print-confirm-row" style="display:none;flex-direction:column;align-items:center;gap:10px;">
          <div style="display:flex;align-items:center;gap:8px;">
            <div style="width:8px;height:8px;border-radius:50%;background:#3b82f6;animation:blink 1.4s infinite;"></div>
            <span style="font-size:11px;font-weight:700;color:#60a5fa;letter-spacing:1.5px;text-transform:uppercase;">Waiting for confirmation</span>
            <div style="width:8px;height:8px;border-radius:50%;background:#3b82f6;animation:blink 1.4s infinite 0.5s;"></div>
          </div>
          <div style="font-size:10px;color:#4a5c7a;font-weight:500;">Attendant must confirm to open gate</div>
        </div>
      </div>
    </div>


    <div class="welcome-banner" id="welcome-banner">
      <div class="welcome-banner-label" id="welcome-banner-label"></div>
      <div class="welcome-banner-text" id="welcome-banner-text"></div>
    </div>

    <div class="barrier-stage">
      <svg id="barrier-svg" viewBox="-20 0 760 360" preserveAspectRatio="xMidYMax meet">
        <defs>
          <pattern id="bstripe" width="26" height="26" patternUnits="userSpaceOnUse">
            <rect width="26" height="26" fill="#e2433d"/>
            <rect width="13" height="26" fill="#fff" opacity="0.92"/>
          </pattern>
          <clipPath id="car-clip">
            <rect x="230" y="0" width="530" height="360"/>
          </clipPath>

          <!-- car paint: dark-light-dark vertical sweep so the hood reads as curved metal -->
          <linearGradient id="carBodyGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#e0594b"/>
            <stop offset="38%" stop-color="#c0392b"/>
            <stop offset="100%" stop-color="#7a1f15"/>
          </linearGradient>
          <linearGradient id="carRoofGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#d3493b"/>
            <stop offset="100%" stop-color="#8e2418"/>
          </linearGradient>
          <linearGradient id="glassGrad" x1="0" y1="0" x2="1" y2="1">
            <stop offset="0%"   stop-color="#eaf6ff" stop-opacity="0.95"/>
            <stop offset="55%"  stop-color="#9cc9e8" stop-opacity="0.82"/>
            <stop offset="100%" stop-color="#4a7fa8" stop-opacity="0.78"/>
          </linearGradient>
          <radialGradient id="headlightGrad" cx="38%" cy="32%" r="68%">
            <stop offset="0%"  stop-color="#fffef6"/>
            <stop offset="55%" stop-color="#fdf0a8"/>
            <stop offset="100%" stop-color="#c79a0d"/>
          </radialGradient>
          <linearGradient id="grilleGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#3a3a42"/>
            <stop offset="100%" stop-color="#101014"/>
          </linearGradient>
          <linearGradient id="bumperGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#8a2419"/>
            <stop offset="100%" stop-color="#551208"/>
          </linearGradient>
          <linearGradient id="chromeGrad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0%"  stop-color="#7d8896"/>
            <stop offset="50%" stop-color="#eef2f5"/>
            <stop offset="100%" stop-color="#7d8896"/>
          </linearGradient>
          <radialGradient id="tireGrad" cx="38%" cy="32%" r="68%">
            <stop offset="0%"  stop-color="#3c3c4a"/>
            <stop offset="65%" stop-color="#1a1a26"/>
            <stop offset="100%" stop-color="#08080d"/>
          </radialGradient>
          <radialGradient id="hubGrad" cx="35%" cy="28%" r="72%">
            <stop offset="0%"  stop-color="#f1f3f5"/>
            <stop offset="55%" stop-color="#aab4bd"/>
            <stop offset="100%" stop-color="#5d6873"/>
          </radialGradient>
          <filter id="softBlur" x="-50%" y="-50%" width="200%" height="200%">
            <feGaussianBlur stdDeviation="5"/>
          </filter>
        </defs>

        <!-- Road -->
        <rect x="-1000" y="325" width="3000" height="60" fill="#121b2d"/>
        <line x1="-1000" y1="325" x2="3000" y2="325" stroke="#2a3a5a" stroke-width="2"/>
        <line x1="-1000" y1="355" x2="3000" y2="355" stroke="#eab308" stroke-width="4" stroke-dasharray="40 30" opacity="0.6"/>

        <!-- CAR SVG removed -->

        <!-- Control box (Hidden) -->
        <g transform="translate(-30, -70) scale(1.4)" style="display:none;">
          <rect x="24" y="118" width="130" height="130" rx="18" fill="#101d36" stroke="#2d4a7a" stroke-width="1.5"/>
          <rect x="32" y="128" width="114" height="28" rx="9" fill="#0a1428"/>
          <text x="89" y="147" fill="#5b6b8c" font-size="10" font-family="Inter,sans-serif" font-weight="700" text-anchor="middle">CONTROL</text>
          <circle cx="56" cy="190" r="14" fill="#ef4444" id="box-led"/>
          <text x="78" y="184" fill="#5b6b8c" font-size="9" font-family="Inter,sans-serif" font-weight="600">STATUS</text>
          <text x="78" y="200" fill="#f87171" font-size="13" font-family="Inter,sans-serif" font-weight="800" id="box-status-txt">CLOSED</text>
          <rect x="34" y="222" width="110" height="16" rx="6" fill="#0a1428"/>
          <text x="89" y="233" fill="#5b6b8c" font-size="9" font-family="monospace" text-anchor="middle">SPAZE-01</text>
        </g>

        <!-- Tap Card replacing Control Box -->
        <foreignObject x="20" y="99" width="180" height="236">
          <div xmlns="http://www.w3.org/1999/xhtml" style="height:100%; display:flex;">
            <div class="tap-card" id="tap-card" style="width:100%; height:100%; margin:0; padding:16px;">
              <!-- default state -->
              <div class="tap-ring" id="tap-ring"><i class="ti ti-credit-card" id="tap-icon"></i></div>
              <div class="tap-title" id="tap-title">Tap Your Card to Enter</div>
              <div class="tap-sub" id="tap-sub">Hold your RFID card near the reader</div>

              <!-- card info overlay (green success) -->
              <div class="card-info" id="card-info">
                <div class="card-check"><i class="ti ti-check"></i></div>
                <div class="card-name" id="card-name">—</div>
                <div class="card-plate" id="card-plate">—</div>
                <div class="card-no" id="card-no">—</div>
              </div>
            </div>
          </div>
        </foreignObject>

        <!-- Available Slots perfectly centered on the screen axis -->
        <foreignObject x="260" y="170" width="200" height="120">
          <div xmlns="http://www.w3.org/1999/xhtml" style="height:100%; display:flex; justify-content:center; align-items:center;">
            <div class="slots-hero" style="display:flex; flex-direction:column; align-items:center; gap:0;">
              <div class="slots-label" style="font-size:18px; font-weight:800; letter-spacing:2px; color:#f8fafc; text-transform:uppercase; margin-bottom:4px; text-shadow:0 2px 4px rgba(0,0,0,0.5);">AVAILABLE SLOTS</div>
              <div class="slots-number" id="slots-available" style="font-size:82px; font-weight:900; line-height:1; color:#4ade80; font-variant-numeric:tabular-nums; letter-spacing:-2px; text-shadow:0px 4px 24px rgba(74,222,128,0.3);">6</div>
            </div>
          </div>
        </foreignObject>

        <!-- Gate post -->
        <rect x="200" y="99" width="28" height="236" rx="10" fill="#243352" stroke="#2d4a7a" stroke-width="1.5"/>

        <!-- Barrier arm: CLOSED=rotate(0deg) horizontal, OPEN=rotate(-90deg) pataas -->
        <g id="barrier-arm" style="transform-origin:214px 110px;transform:rotate(0deg);transition:transform 0.9s cubic-bezier(0.4,0,0.2,1)">
          <rect x="214" y="99" width="498" height="22" rx="11" fill="#1a2438" stroke="#2d4a7a" stroke-width="1.5"/>
          <rect x="214" y="101" width="496" height="18" rx="9" fill="url(#bstripe)"/>
          <circle cx="702" cy="110" r="11" fill="#ef4444" stroke="#0d1626" stroke-width="2"/>
          <circle cx="214" cy="110" r="15" fill="#2563eb" stroke="#1d4ed8" stroke-width="1.5"/>
        </g>


      </svg>
    </div>
    <div class="hero-bottom"></div>
  </div>
</div>

<div class="footer">
  <div style="display:flex;gap:18px;">
    <span class="footer-txt" id="ft-device">device: spaze-01</span>
    <span class="footer-txt">ip: 192.168.1.130</span>
  </div>
  <span class="footer-txt">spaze parking system v1.0</span>
</div>

<script>
const ARM           = document.getElementById('barrier-arm'),
      BOX_LED       = document.getElementById('box-led'),
      BOX_ST        = document.getElementById('box-status-txt'),
      CLK           = document.getElementById('clk'),
      DTE           = document.getElementById('dte'),
      NET_PILL      = document.getElementById('net-pill'),
      NET_TXT       = document.getElementById('net-txt'),
      WELCOME_BANNER= document.getElementById('welcome-banner'),
      WELCOME_TEXT  = document.getElementById('welcome-banner-text'),
      PRINT_OVERLAY = document.getElementById('print-overlay'),
      PRINT_TITLE   = document.getElementById('print-title'),
      PRINT_SUB     = document.getElementById('print-sub'),
      PRINT_LED     = document.getElementById('print-led'),
      PRINT_ICON    = document.getElementById('print-icon'),
      TAP_CARD      = document.getElementById('tap-card'),
      TAP_RING      = document.getElementById('tap-ring'),
      TAP_ICON      = document.getElementById('tap-icon'),
      TAP_TITLE     = document.getElementById('tap-title'),
      TAP_SUB       = document.getElementById('tap-sub'),
      CARD_INFO     = document.getElementById('card-info'),
      CARD_NAME     = document.getElementById('card-name'),
      CARD_PLATE    = document.getElementById('card-plate'),
      CARD_NO       = document.getElementById('card-no')

const DAYS   = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat']
const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
let resetTimer = null
let cardTimer  = null
let gateMs     = 3000   // updated from /config → RelayDurationMsTapcard

function tick(){
  const n = new Date()
  CLK.textContent = n.toTimeString().slice(0,8)
  DTE.textContent = DAYS[n.getDay()]+', '+MONTHS[n.getMonth()]+' '+n.getDate()+' '+n.getFullYear()
}
setInterval(tick,1000); tick()

let lastGateOpenTime = 0;

async function renderSlots(){
  try {
    const res = await fetch('/api/slots')
    if(res.ok) {
      const data = await res.json()
      if (Date.now() - lastGateOpenTime < 7000) return;
      const free = data.available
      const numEl = document.getElementById('slots-available')
      numEl.textContent = free
      numEl.className = 'slots-number' + (free === 0 ? ' full' : free <= 2 ? ' low' : '')
    }
  } catch(e) {}
}
renderSlots()
setInterval(renderSlots, 5000)

function applyTicketConfig(cfg){
  WELCOME_TEXT.textContent=(cfg||{}).CenterText||'WELCOME'
  const raw = parseInt((cfg||{}).RelayDurationMsTapcard)
  if(!isNaN(raw) && raw > 0){
    gateMs = raw
    // sync barrier arm CSS transition to the relay duration
    ARM.style.transition = `transform ${(gateMs/1000).toFixed(2)}s cubic-bezier(0.4,0,0.2,1)`
  }
}
function loadTicketConfig(){
  fetch('/config').then(r=>r.json()).then(applyTicketConfig).catch(()=>{})
}
loadTicketConfig()
setInterval(loadTicketConfig,60000)

let resetUiTimer = null;

/* ── RESET sidebar tap card to default ── */
function resetTapCard(){
  // Start the fade out by removing the show class
  CARD_INFO.classList.remove('show');
  
  // Wait for the 0.35s CSS opacity transition to finish before resetting the colors and text
  if (resetUiTimer) clearTimeout(resetUiTimer);
  resetUiTimer = setTimeout(() => {
    TAP_CARD.classList.remove('success','printing','error','expired','already-parked')
    TAP_ICON.className='ti ti-credit-card'
    TAP_TITLE.textContent='Tap Your Card to Enter'
    TAP_SUB.textContent='Hold your RFID card near the reader'
    CARD_INFO.className='card-info'
  }, 400);
}

/* ── Show green card success in sidebar ── */
function showCardSuccess(data){
  if(cardTimer) clearTimeout(cardTimer)
  if(resetUiTimer) clearTimeout(resetUiTimer)
  TAP_CARD.classList.add('success')
  TAP_CARD.classList.remove('printing','error','expired','already-parked')
  TAP_ICON.className='ti ti-check'
  TAP_TITLE.textContent='Card Accepted!'
  TAP_SUB.textContent=''
  CARD_NAME.textContent = data.ownerName || 'Registered Card'
  CARD_PLATE.textContent = data.plateNo  || '—'
  CARD_NO.textContent   = 'Card: ' + (data.cardNo || '—')
  CARD_INFO.className = 'card-info show'
  cardTimer = setTimeout(resetTapCard, gateMs)
}

/* ── Show print state in sidebar ── */
function showPrintState(){
  if(cardTimer) clearTimeout(cardTimer)
  if(resetUiTimer) clearTimeout(resetUiTimer)
  TAP_CARD.classList.add('printing')
  TAP_CARD.classList.remove('success','error','expired','already-parked')
  TAP_ICON.className='ti ti-printer'
  TAP_TITLE.textContent='Printing Ticket...'
  TAP_SUB.textContent='Please wait'
  CARD_INFO.classList.remove('show')
}

/* ── Show card error (unregistered, expired, already-parked) ── */
function showCardError(state, cardNo, extraMsg) {
  if(cardTimer) clearTimeout(cardTimer)
  if(resetUiTimer) clearTimeout(resetUiTimer)
  TAP_CARD.classList.remove('success','printing','expired','error','already-parked')
  TAP_CARD.classList.add(state)         // 'error', 'expired', or 'already-parked'
  
  if (state === 'expired') {
    TAP_ICON.className = 'ti ti-calendar-x'
    TAP_TITLE.textContent = 'Card Expired!'
  } else if (state === 'already-parked') {
    TAP_ICON.className = 'ti ti-circle-x'
    TAP_TITLE.textContent = 'Already Inside!'
  } else {
    TAP_ICON.className = 'ti ti-credit-card-off'
    TAP_TITLE.textContent = 'Card Not Registered'
  }
  
  TAP_SUB.textContent = ''
  CARD_NAME.textContent = extraMsg || (state === 'expired' ? 'Please renew your card' : 
                                       state === 'already-parked' ? 'Card is already inside' : 
                                       'Contact parking admin')
  
  if (state === 'expired') {
    CARD_PLATE.textContent = 'EXPIRED'
  } else if (state === 'already-parked') {
    CARD_PLATE.textContent = 'ALREADY PARKED'
  } else {
    CARD_PLATE.textContent = 'UNREGISTERED'
  }
  
  CARD_NO.textContent = 'Card: ' + (cardNo || '—')
  CARD_INFO.className = 'card-info ' + state + ' show'
  cardTimer = setTimeout(resetTapCard, 2500)
}

async function checkAndShowCard(cardNo, originalData) {
  try {
    const res = await fetch('/api/cards/check/' + encodeURIComponent(cardNo))
    if (!res.ok) { showCardError('error', cardNo, null); return; }
    const d = await res.json()
    
    // Prevent race condition where real event was faster and already showed success/opened gate
    if (TAP_CARD.classList.contains('success') || (Date.now() - lastGateOpenTime < 4000)) return;

    if (d.status === 'expired') {
      const exp = d.expiry ? new Date(d.expiry).toLocaleDateString() : ''
      showCardError('expired', cardNo, 'Expired: ' + exp)
    } else if (d.status === 'already-parked') {
      showCardError('already-parked', cardNo, 'Card is already inside')
    } else if (d.status === 'unregistered') {
      showCardError('error', cardNo, null)
    } else if (d.status === 'valid') {
      // Card is valid — show success and open gate using card data from API
      const syntheticData = {
        cardNo:     cardNo,
        ownerName:  d.owner || (originalData && originalData.ownerName) || '',
        plateNo:    d.plateNo || (originalData && originalData.plateNo) || '',
        serialNo:   (originalData && originalData.serialNo) || '',
        actionType: 'CardTap+GateOpen'
      }
      handleCardTap(syntheticData)
    }
  } catch(e) {
    showCardError('error', cardNo, null)
  }
}

/* ── Barrier ── */
function setBarrier(open){
  ARM.style.transform = open ? 'rotate(-90deg)' : 'rotate(0deg)'
  BOX_LED.setAttribute('fill', open ? '#22c55e' : '#ef4444')
  BOX_ST.textContent = open ? 'OPEN' : 'CLOSED'
  BOX_ST.setAttribute('fill', open ? '#4ade80' : '#f87171')
  WELCOME_BANNER.classList.toggle('hidden', open)
}

/* ── Event handlers ── */

// CardTap — registered card → show card info + open gate
// CardTap+GateOpen — same
function handleCardTap(data){
  if(resetTimer) clearTimeout(resetTimer)
  document.getElementById('ft-device').textContent='device: '+(data.serialNo||'spaze-01')
  showCardSuccess(data)
  // open gate if ownerName present OR actionType includes GateOpen
  const at = (data.actionType||'').toLowerCase()
  if(data.ownerName || at.includes('gateopen')){
    setBarrier(true)
    resetTimer = setTimeout(()=>setBarrier(false), gateMs)
  } else {
    setBarrier(false)
  }
}

// Print only — show printing then "Waiting for confirmation" state
// Gate stays CLOSED until attendant confirms (sends Print+GateOpen from their system)
let printWaitTimer    = null
let printAnimTimer    = null
let printPollInterval = null
let printStartTime    = 0   // timestamp when printing began

function handlePrintOnly(data){
  if(resetTimer) clearTimeout(resetTimer)
  if(printWaitTimer) clearTimeout(printWaitTimer)
  if(printAnimTimer) clearTimeout(printAnimTimer)
  if(printPollInterval) clearInterval(printPollInterval)
  document.getElementById('ft-device').textContent='device: '+(data.serialNo||'spaze-01')
  printStartTime = Date.now()          // record when printing started

  // Reset confirm row first
  const confirmRow = document.getElementById('print-confirm-row')
  confirmRow.style.display = 'none'
  document.getElementById('print-icon-wrap').style.background = 'rgba(251,191,36,.12)'
  document.getElementById('print-icon-wrap').style.borderColor = 'rgba(251,191,36,.4)'

  // Show overlay in printing state
  PRINT_TITLE.textContent = 'Printing ticket...'
  PRINT_SUB.textContent   = 'Please wait'
  PRINT_LED.style.background = '#fbbf24'
  PRINT_LED.style.animation  = 'blink 1s infinite'
  PRINT_ICON.style.color     = '#fbbf24'
  PRINT_OVERLAY.style.display = 'flex'

  // After 1.4s: show ticket printed + waiting for confirmation
  printAnimTimer = setTimeout(() => {
    PRINT_TITLE.textContent = 'Ticket printed \u2713'
    PRINT_SUB.textContent   = ''
    PRINT_LED.style.background = '#22c55e'
    PRINT_LED.style.animation  = 'none'
    PRINT_ICON.style.color     = '#4ade80'
    document.getElementById('print-icon-wrap').style.background   = 'rgba(34,197,94,.12)'
    document.getElementById('print-icon-wrap').style.borderColor  = 'rgba(34,197,94,.4)'
    confirmRow.style.display = 'flex'
  }, 1400)

  // Start polling proxy endpoint for attendant confirmation
  const actionId = data.Id || data.id
  const cardNo = data.cardNo || data.CardNo || ''
  const serialNo = data.serialNo || data.SerialNo || ''

  let pollUrl = '/api/parking-action/status'
  if (actionId) {
    pollUrl += '/' + actionId
  } else {
    pollUrl += '?cardNo=' + encodeURIComponent(cardNo) + '&serialNo=' + encodeURIComponent(serialNo)
  }

  printPollInterval = setInterval(() => {
    fetch(pollUrl)
      .then(r => r.json())
      .then(res => {
        if (res.actionType && res.actionType.toLowerCase().includes('gateopen')) {
          clearInterval(printPollInterval)
          if (printWaitTimer) clearTimeout(printWaitTimer)
          handlePrintGateOpen(data)
        }
      })
      .catch(() => {})
  }, 3000)  // Reduced from 1500 ms — cuts upstream HTTP calls 50% on ARM

  // Safety auto-close after 30 seconds if attendant never confirms
  printWaitTimer = setTimeout(() => {
    if (printPollInterval) clearInterval(printPollInterval)
    PRINT_OVERLAY.style.display = 'none'
    confirmRow.style.display = 'none'
    resetTapCard()
  }, 30000)
}

// Print+GateOpen — attendant confirmed on their system → open barrier
// The backend updates the Print record to Print+GateOpen when attendant confirms.
// This SSE event is the REAL confirmation — always respond to it immediately.
function handlePrintGateOpen(data){
  if(resetTimer) clearTimeout(resetTimer)
  if(printWaitTimer) clearTimeout(printWaitTimer)
  if(printAnimTimer) clearTimeout(printAnimTimer)
  if(printPollInterval) clearInterval(printPollInterval)

  document.getElementById('ft-device').textContent =
    'device: ' + (data.serialNo || 'spaze-01')

  const overlayVisible = PRINT_OVERLAY.style.display === 'flex'
  // Keep overlay on screen long enough to be visible (at least 5 seconds)
  const showMs = Math.max(gateMs, 5000)

  if (overlayVisible) {
    // Overlay was in "Waiting" state — attendant just confirmed, switch to gate-open
    PRINT_TITLE.textContent = 'Gate Opening...'
    PRINT_SUB.textContent   = 'Please proceed'
    PRINT_LED.style.background = '#22c55e'
    PRINT_LED.style.animation  = 'blink 0.5s infinite'
    PRINT_ICON.className = 'ti ti-door-enter'
    PRINT_ICON.style.color = '#4ade80'
    document.getElementById('print-icon-wrap').style.background  = 'rgba(34,197,94,.15)'
    document.getElementById('print-icon-wrap').style.borderColor = 'rgba(34,197,94,.5)'
    document.getElementById('print-confirm-row').style.display = 'none'
  } else {
    // No prior Print event (backend sent only Print+GateOpen)
    // Show brief confirmation screen before opening
    PRINT_TITLE.textContent = 'Ticket Printed \u2713'
    PRINT_SUB.textContent   = 'Gate opening — please proceed'
    PRINT_LED.style.background = '#22c55e'
    PRINT_LED.style.animation  = 'none'
    PRINT_ICON.className = 'ti ti-printer'
    PRINT_ICON.style.color = '#4ade80'
    document.getElementById('print-icon-wrap').style.background  = 'rgba(34,197,94,.12)'
    document.getElementById('print-icon-wrap').style.borderColor = 'rgba(34,197,94,.4)'
    document.getElementById('print-confirm-row').style.display = 'none'
    PRINT_OVERLAY.style.display = 'flex'
  }

  // Open the barrier
  setBarrier(true)

  // Close overlay and barrier after showMs
  resetTimer = setTimeout(() => {
    PRINT_OVERLAY.style.display = 'none'
    setBarrier(false)
    resetTapCard()
  }, showMs)
}

/* ── SSE dispatcher ── */
function dispatch(d){
  const at   = (d.actionType || d.ActionType || d.type || '').toLowerCase()
  const type = (d.type || '').toLowerCase()
  const trigger = (d.ActionTrigger || d.actionTrigger || '').toLowerCase()

  // Ignore exit/out actions on this entrance inlet display
  const isOut = d.OutAction || d.outAction || 
                d.Reader === 2 || d.reader === 2 || 
                d.serialNo === 'ECC9FF14C76F' || d.SerialNo === 'ECC9FF14C76F' ||
                trigger.includes('exit') || 
                at.includes('exit') || 
                at.includes('out')
  if (isOut) {
    return
  }

  const hasPrint   = at.includes('print')
  const hasGate    = at.includes('gateopen')
  const hasCardTap = at.includes('cardtap') || type === 'cardtap'

  // Handle already parked card rejection (only if gate was NOT opened and action type is CardTap!)
  if (trigger.includes('already parked') && hasCardTap && !hasGate) {
    showCardError('already-parked', d.cardNo || d.CardNo || '', 'Card is already inside')
    return
  }


  // Optimistic slot decrement whenever gate opens
  if (hasGate) {
    lastGateOpenTime = Date.now()
    const numEl = document.getElementById('slots-available')
    if (numEl) {
      let current = parseInt(numEl.textContent)
      if (!isNaN(current) && current > 0) {
        const free = current - 1
        numEl.textContent = free
        numEl.className = 'slots-number' + (free === 0 ? ' full' : free <= 2 ? ' low' : '')
      }
    }
    setTimeout(() => { lastGateOpenTime = 0 }, gateMs + 2000)
  }

  if (hasPrint && hasGate) {
    // Print+GateOpen → print popup + open barrier
    handlePrintGateOpen(d); return
  }

  if (hasPrint && !hasGate) {
    // Print only → print popup, barrier stays CLOSED
    handlePrintOnly(d); return
  }

  if (hasCardTap && hasGate) {
    // CardTap+GateOpen → green card success + open barrier
    handleCardTap(d); return
  }

  if (hasGate && !hasCardTap && !hasPrint) {
    // Bare GateOpen → just raise barrier, no card panel
    setBarrier(true)
    if (resetTimer) clearTimeout(resetTimer)
    resetTimer = setTimeout(() => setBarrier(false), gateMs)
    return
  }

  if (hasCardTap && !hasGate) {
    // CardTap without GateOpen → look up card status
    checkAndShowCard(d.cardNo || d.CardNo || '', d)
    return
  }
}

function checkNet(){
  fetch('/ping').then(()=>{
    NET_PILL.className='status-pill online'; NET_TXT.textContent='ONLINE'
  }).catch(()=>{
    NET_PILL.className='status-pill offline'; NET_TXT.textContent='OFFLINE'
  })
}
setInterval(checkNet,10000)

// SSE connection — reconnect watchdog replaces hard page reload (no CDN re-fetch on ARM)
let es, lastSseMsg = Date.now();

function connectSse() {
  if (es) { try { es.close(); } catch(_) {} }
  es = new EventSource('/events');
  es.onmessage = e => {
    lastSseMsg = Date.now();
    try { dispatch(JSON.parse(e.data)); } catch(_) {}
  };
  es.onerror = () => { lastSseMsg = Date.now(); };
}
connectSse();

// Watchdog: if SSE silent >90 s, reconnect EventSource only — never reload the page
// This avoids the 60-second freeze + CDN re-fetch that was killing the ARM device
setInterval(() => {
  if (Date.now() - lastSseMsg > 90000) {
    console.log('[watchdog] SSE silent >90s — reconnecting EventSource');
    connectSse();
  }
}, 30000);

// Hero Panel Slideshow
const slideImages = [
  '/assets/viber_image_2026-06-20_13-24-31-993.jpg',
  '/assets/viber_image_2026-06-20_13-25-05-630.jpg',
  '/assets/viber_image_2026-06-20_13-26-24-758.jpg'
];
let currentSlideIdx = 0;
const bg1 = document.getElementById('bg1');
const bg2 = document.getElementById('bg2');
let activeBg = bg1;

function nextSlide() {
  currentSlideIdx = (currentSlideIdx + 1) % slideImages.length;
  const nextBg = activeBg === bg1 ? bg2 : bg1;
  nextBg.style.backgroundImage = `url('${slideImages[currentSlideIdx]}')`;
  nextBg.style.opacity = 1;
  activeBg.style.opacity = 0;
  activeBg = nextBg;
}
bg1.style.backgroundImage = `url('${slideImages[0]}')`;
bg1.style.opacity = 1;
bg2.style.opacity = 0;
setInterval(nextSlide, 10000);

</script>
</body>
</html>"""

def broadcast(payload):
    """Push to all SSE clients. Dead/slow clients (full queue) are pruned automatically."""
    dead = []
    with clients_lock:
        for q in clients:
            try:
                q.put_nowait(payload)
            except queue.Full:
                dead.append(q)   # client disconnected or is too slow
    if dead:
        with clients_lock:
            for q in dead:
                if q in clients:
                    clients.remove(q)

def fetch_ticket_config():
    global ticket_config_cache
    while True:
        try:
            r = requests.get(TICKET_CONFIG_URL, timeout=5)
            if r.ok:
                ticket_config_cache = r.json()
        except Exception as ex:
            print(f"[config] fetch failed: {ex}")
        time.sleep(30)

def fetch_parking_actions():
    """Poll ParkingAction API every 20 s (was 5 s) and cache result for status endpoint."""
    global cached_available_slots, cached_parking_actions
    while True:
        try:
            capacity = int(ticket_config_cache.get("Capacity", 100))
        except (ValueError, TypeError):
            capacity = 100

        try:
            r = requests.get("http://192.168.1.100:5050/api/ParkingAction/device/1", timeout=5)
            actions = r.json() if r.ok else []

            # Update shared cache used by /api/parking-action/status (avoids live HTTP there)
            with cached_parking_actions_lock:
                cached_parking_actions = actions

            occupied = sum(
                1 for a in actions
                if (a.get("InAction") or "") and not (a.get("OutAction") or "")
            )
            cached_available_slots = {"available": max(0, capacity - occupied), "capacity": capacity}
        except Exception as ex:
            print(f"[slots] fetch failed: {ex}")

        time.sleep(20)   # Was 5 s — cuts polling from 12×/min to 3×/min on ARM

def sse_relay():
    while True:
        try:
            print("[relay] Connecting to ASP.NET SSE...")
            with requests.get(ASP_NET_SSE, stream=True, timeout=None) as r:
                print("[relay] Connected!")
                for line in r.iter_lines():
                    if line:
                        decoded = line.decode('utf-8') if isinstance(line, bytes) else line
                        if decoded.startswith('data:'):
                            js = decoded[5:].strip()
                            print(f"[relay] Event received: {js}")
                            try:
                                d = json.loads(js)
                                
                                # Handle rawMqtt readCard events (when backend doesn't emit CardTap for rejected cards)
                                if d.get('type') == 'rawMqtt' and d.get('data'):
                                    try:
                                        inner = json.loads(d['data'])
                                        if inner.get('method') == 'readCard':
                                            d = {
                                                'type': 'cardtap',
                                                'serialNo': inner.get('serialNo', ''),
                                                'cardNo': inner.get('data', {}).get('cardNo', '')
                                            }
                                            js = json.dumps(d)
                                    except Exception:
                                        pass

                                event_serial = d.get('serialNo') or d.get('SerialNo') or ''
                                if device_serial_no and event_serial and event_serial != device_serial_no:
                                    continue

                                at = (d.get('actionType') or d.get('ActionType') or d.get('type') or '').lower()
                                # Forward any card/gate/print event
                                if (d.get('type') in ('cardtap', 'cardTap', 'printTicket')
                                        or 'gateopen' in at or 'gate' in at
                                        or 'print' in at or 'cardtap' in at):
                                    broadcast(js)
                            except Exception:
                                pass
        except Exception as ex:
            print(f"[relay] Disconnected: {ex} — retry in 5s")
            time.sleep(5)

@app.route('/')
def index():
    return render_template_string(KIOSK_HTML)

@app.route('/config')
def config():
    return jsonify(ticket_config_cache)

@app.route('/api/cards/check/<card_no>')
def check_card(card_no):
    import datetime
    try:
        # Check if already parked by checking the actions list
        r_actions = requests.get("http://192.168.1.100:5050/api/ParkingAction/device/1", timeout=3)
        if r_actions.ok:
            actions = r_actions.json()
            for a in actions:
                c_no = a.get("CardNo") or a.get("cardNo") or ""
                if c_no == card_no:
                    in_a = a.get("InAction") or a.get("inAction") or ""
                    out_a = a.get("OutAction") or a.get("outAction") or ""
                    # Ignore rejection/warning records (which have no InAction and are never updated with an OutAction).
                    # Only check the most recent actual entry record to determine if they are inside.
                    if in_a:
                        if not out_a:
                            return jsonify({
                                "status": "already-parked",
                                "owner": a.get("OwnerName") or "Registered Card",
                                "plateNo": a.get("PlateNo") or "—"
                            })
                        else:
                            # The most recent entry has a corresponding exit, so the card is not parked.
                            break

        r = requests.get(
            f"http://192.168.1.100:5050/api/Cards",
            params={"search": card_no},
            timeout=5
        )
        if not r.ok:
            return jsonify({"status": "unregistered"})
        data = r.json()
        items = data.get("items", [])
        # Find exact match on CardNo
        card = next((c for c in items if c.get("CardNo") == card_no), None)
        if not card:
            return jsonify({"status": "unregistered"})
        # Check IsActive
        if not card.get("IsActive", True):
            return jsonify({"status": "unregistered"})
        # Check expiry: expired if ExpiryDate is today OR before today
        expiry_str = card.get("ExpiryDate") or ""
        if expiry_str:
            try:
                expiry_dt = datetime.datetime.fromisoformat(expiry_str.replace("Z", ""))
                if expiry_dt.date() <= datetime.date.today():
                    return jsonify({"status": "expired", "expiry": expiry_str, "owner": card.get("OwnerName")})
            except Exception:
                pass
        return jsonify({"status": "valid", "owner": card.get("OwnerName"), "plateNo": card.get("PlateNo"), "cardType": card.get("CardType")})
    except Exception as ex:
        print(f"[card-check] failed: {ex}")
        return jsonify({"status": "unregistered"}), 200

@app.route('/api/slots')
def get_slots():
    return jsonify(cached_available_slots)

@app.route('/ping')
def ping():
    return jsonify({'ok': True})

@app.route('/events')
def events():
    def stream():
        q = queue.Queue(maxsize=10)  # Bounded — dead clients auto-pruned by broadcast()
        with clients_lock:
            clients.append(q)
        try:
            yield 'data: {"type":"connected"}\n\n'
            while True:
                try:
                    msg = q.get(timeout=30)
                    yield f'data: {msg}\n\n'
                except queue.Empty:
                    yield ': ping\n\n'
        except GeneratorExit:
            with clients_lock:
                if q in clients:
                    clients.remove(q)
    return Response(stream(), mimetype='text/event-stream',
                    headers={'Cache-Control':'no-cache','X-Accel-Buffering':'no'})

@app.route('/api/parking-action/status')
@app.route('/api/parking-action/status/<int:action_id>')
def get_parking_action_status(action_id=None):
    """Serve from in-memory cache — eliminates live HTTP call on every 3 s print-poll."""
    card_no = request.args.get('cardNo', '')
    serial_no = request.args.get('serialNo', '')

    with cached_parking_actions_lock:
        actions = list(cached_parking_actions)   # snapshot under lock

    if action_id is not None:
        action = next((a for a in actions if a.get("Id") == action_id or a.get("id") == action_id), None)
        if action:
            return jsonify({"actionType": action.get("ActionType") or action.get("actionType") or ""})

    # Fallback: most recent print action matching this card / serial
    for a in actions:
        c_no = a.get("CardNo") or a.get("cardNo") or ""
        s_no = a.get("SerialNo") or a.get("serialNo") or ""
        at  = (a.get("ActionType") or a.get("actionType") or "").lower()
        if "print" in at and (not serial_no or s_no == serial_no):
            if not card_no or c_no == card_no:
                return jsonify({"actionType": a.get("ActionType") or a.get("actionType") or ""})

    return jsonify({"actionType": ""})

@app.route('/api/ParkingAction', methods=['POST'])
def parking_action():
    data = request.get_json(force=True, silent=True) or {}
    event_serial = data.get('SerialNo', data.get('serialNo', ''))
    if device_serial_no and event_serial and event_serial != device_serial_no:
        print(f"[post-check] Ignoring POST event from different device serial: {event_serial}")
        return jsonify({'logged': False, 'reason': 'device mismatch'}), 200

    action_type = data.get('ActionType', data.get('actionType', 'CardTap'))
    at_lower = action_type.lower()

    if 'print' in at_lower and 'gate' in at_lower:
        event_type = 'printTicket'
    elif 'print' in at_lower:
        event_type = 'printTicket'
    else:
        event_type = 'cardTap'

    payload_dict = {
        'type':       event_type,
        'serialNo':   data.get('SerialNo',   data.get('serialNo',   '')),
        'actionType': action_type,
        'cardNo':     data.get('CardNo',     data.get('cardNo',     '')),
        'ownerName':  data.get('OwnerName',  data.get('ownerName',  '')),
        'plateNo':    data.get('PlateNo',    data.get('plateNo',    '')),
        'cardType':   data.get('CardType',   data.get('cardType',   '')),
        'reader':     data.get('Reader',     data.get('reader',     0)),
    }
    for k, v in data.items():
        payload_dict[k] = v
        payload_dict[k.lower()] = v

    payload = json.dumps(payload_dict)
    broadcast(payload)
    return jsonify({'logged': True})

def _startup():
    """Initialize background threads.
    Called by gunicorn post_fork hook (see gunicorn_config.py) or __main__.
    """
    init_device_serial()
    threading.Thread(target=sse_relay,             daemon=True).start()
    threading.Thread(target=fetch_ticket_config,   daemon=True).start()
    threading.Thread(target=fetch_parking_actions, daemon=True).start()

if __name__ == '__main__':
    _startup()
    app.run(host='0.0.0.0', port=5000, threaded=True)