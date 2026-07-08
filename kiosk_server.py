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

def get_ci(d, key):
    """Case-insensitive and underscore-insensitive dictionary lookup."""
    if not d:
        return None
    key_lower = key.lower().replace("_", "")
    for k, v in d.items():
        if k.lower().replace("_", "") == key_lower:
            return v
    return None

def is_valid_action_str(val):
    """Determine if an action timestamp string is valid and not null/empty."""
    if not val:
        return False
    if isinstance(val, str):
        val_strip = val.strip()
        if val_strip.lower() in ("", "null", "none"):
            return False
        return True
    return True

ticket_config_cache = {
    "ParkingName": "SPAZE PARKING",
    "CenterText": "WELCOME TO MEGALAND"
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
.kiosk-container{display:flex;flex-direction:column;align-items:center;justify-content:center;gap:24px;flex:1;width:100%;z-index:10;}
.tap-card{background:transparent;border:none;border-radius:16px;padding:29px 19px;text-align:center;display:flex;flex-direction:column;align-items:center;gap:18px;justify-content:center;width:336px;height:216px;position:relative;overflow:hidden;}
.tap-ring{width:95px;height:95px;border-radius:50%;border:2px solid #3b82f6;background:rgba(59,130,246,.1);display:flex;align-items:center;justify-content:center;flex-shrink:0;}
.tap-ring i{font-size:43px;color:#60a5fa;}
.tap-title{font-size:25px;font-weight:700;color:#f1f5f9;}
.tap-sub{font-size:18px;color:#7e8fb3;font-weight:500;line-height:1.4;}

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
  gap:14px;padding:26px;
  opacity:0;pointer-events:none;
  z-index:10;
}
.card-info.show{opacity:1;}
.card-check{width:80px;height:80px;border-radius:50%;background:rgba(34,197,94,.18);border:2px solid #22c55e;display:flex;align-items:center;justify-content:center;}
.card-check i{font-size:38px;color:#4ade80;}
.card-name{font-size:26px;font-weight:800;color:#f1f5f9;text-align:center;}
.card-plate{font-size:20px;font-weight:700;color:#60a5fa;letter-spacing:1px;background:#0d1e38;border:1px solid #2d4a7a;border-radius:6px;padding:6px 17px;}
.card-no{font-size:16px;color:#5b6b8c;font-family:'JetBrains Mono',monospace;}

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

/* ── PRINTING OVERLAY STATE ── */
.print-info {
  position:absolute;top:0;left:0;right:0;bottom:0;
  background:transparent;
  border-radius:16px;
  display:flex;flex-direction:column;align-items:center;justify-content:center;
  gap:14px;padding:26px;
  opacity:0;pointer-events:none;
  z-index:10;
}
.print-info.show { opacity:1; }
.print-led-indicator { width:80px;height:80px;border-radius:50%;background:rgba(251,191,36,0.15);border:2px solid #fbbf24;display:flex;align-items:center;justify-content:center; }
.print-led-indicator i { font-size:38px;color:#fbbf24; }
.print-state-title { font-size:26px;font-weight:800;color:#f1f5f9;text-align:center; }
.print-state-sub { font-size:19px;font-weight:700;color:#60a5fa;letter-spacing:1px;text-transform:uppercase;text-align:center; }
.print-state-desc { font-size:16px;color:#5b6b8c;font-family:'JetBrains Mono',monospace;text-align:center; }

/* Hide default base elements when overlay is active */
.tap-card.success .tap-ring, .tap-card.success .tap-title, .tap-card.success .tap-sub,
.tap-card.error .tap-ring, .tap-card.error .tap-title, .tap-card.error .tap-sub,
.tap-card.expired .tap-ring, .tap-card.expired .tap-title, .tap-card.expired .tap-sub,
.tap-card.already-parked .tap-ring, .tap-card.already-parked .tap-title, .tap-card.already-parked .tap-sub,
.tap-card.printing .tap-ring, .tap-card.printing .tap-title, .tap-card.printing .tap-sub {
  opacity: 0;
  pointer-events: none;
}

.barrier-lbl{font-size:11px;font-weight:700;color:#7e8fb3;letter-spacing:2px;text-transform:uppercase;text-align:center;display:flex;align-items:center;gap:6px;}
.barrier-lbl i{font-size:13px;color:#3b82f6;}

.welcome-banner{width:100%;padding:30px 16px 10px;text-align:center;flex-shrink:0;opacity:1;overflow:hidden;max-width:100%;margin:0 auto;}
.welcome-banner.hidden{opacity:0;pointer-events:none;}
.welcome-banner-label{display:none;}
.welcome-banner-text{font-size:58px;font-weight:900;color:#ffffff;letter-spacing:2px;line-height:1.1;text-transform:uppercase;text-shadow:0px 4px 20px rgba(0,0,0,0.6);white-space:nowrap;}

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


    <div class="welcome-banner" id="welcome-banner">
      <div class="welcome-banner-label" id="welcome-banner-label"></div>
      <div class="welcome-banner-text" id="welcome-banner-text"></div>
    </div>

    <div class="kiosk-container">
      <div class="tap-card" id="tap-card">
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

        <!-- printing overlay (minimal layout inside card) -->
        <div class="print-info" id="print-info">
          <div class="print-led-indicator" id="print-led-ind"><i class="ti ti-printer" id="print-state-icon"></i></div>
          <div class="print-state-title" id="print-state-title">Printing ticket...</div>
          <div class="print-state-sub" id="print-state-sub">Please wait</div>
          <div class="print-state-desc" id="print-state-desc"></div>
        </div>
      </div>

      <div class="slots-hero">
        <div class="slots-label">AVAILABLE SLOTS</div>
        <div class="slots-number" id="slots-available">--</div>
      </div>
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
      PRINT_INFO        = document.getElementById('print-info'),
      PRINT_LED_IND     = document.getElementById('print-led-ind'),
      PRINT_STATE_ICON  = document.getElementById('print-state-icon'),
      PRINT_STATE_TITLE = document.getElementById('print-state-title'),
      PRINT_STATE_SUB   = document.getElementById('print-state-sub'),
      PRINT_STATE_DESC  = document.getElementById('print-state-desc'),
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
  if (WELCOME_TEXT) WELCOME_TEXT.textContent=(cfg||{}).CenterText||'WELCOME'
  const raw = parseInt((cfg||{}).RelayDurationMsTapcard)
  if(!isNaN(raw) && raw > 0){
    gateMs = raw
    // sync barrier arm CSS transition to the relay duration
    if (ARM) ARM.style.transition = `transform ${(gateMs/1000).toFixed(2)}s cubic-bezier(0.4,0,0.2,1)`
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
  if (PRINT_INFO) PRINT_INFO.classList.remove('show');
  
  if (resetUiTimer) clearTimeout(resetUiTimer);
  resetUiTimer = setTimeout(() => {
    TAP_CARD.classList.remove('success','printing','error','expired','already-parked')
    TAP_ICON.className='ti ti-credit-card'
    TAP_TITLE.textContent='Tap Your Card to Enter'
    TAP_SUB.textContent='Hold your RFID card near the reader'
    CARD_INFO.className='card-info'
    if (PRINT_INFO) {
      PRINT_INFO.className = 'print-info';
      PRINT_STATE_TITLE.textContent = 'Printing ticket...';
      PRINT_STATE_SUB.textContent = 'Please wait';
      PRINT_STATE_DESC.textContent = '';
      PRINT_LED_IND.style.background = 'rgba(251,191,36,0.15)';
      PRINT_LED_IND.style.borderColor = '#fbbf24';
      PRINT_LED_IND.style.animation = 'none';
      PRINT_STATE_ICON.className = 'ti ti-printer';
      PRINT_STATE_ICON.style.color = '#fbbf24';
    }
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
  if (ARM) ARM.style.transform = open ? 'rotate(-90deg)' : 'rotate(0deg)'
  if (BOX_LED) BOX_LED.setAttribute('fill', open ? '#22c55e' : '#ef4444')
  if (BOX_ST) {
    BOX_ST.textContent = open ? 'OPEN' : 'CLOSED'
    BOX_ST.setAttribute('fill', open ? '#4ade80' : '#f87171')
  }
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

  // Show print state in card
  TAP_CARD.classList.add('printing')
  TAP_CARD.classList.remove('success','error','expired','already-parked')
  CARD_INFO.classList.remove('show')

  if (PRINT_INFO) {
    PRINT_STATE_TITLE.textContent = 'Printing ticket...'
    PRINT_STATE_SUB.textContent   = 'Please wait'
    PRINT_STATE_DESC.textContent  = ''
    PRINT_LED_IND.style.background = 'rgba(251,191,36,0.15)'
    PRINT_LED_IND.style.borderColor = '#fbbf24'
    PRINT_LED_IND.style.animation  = 'none'
    PRINT_STATE_ICON.className     = 'ti ti-printer'
    PRINT_STATE_ICON.style.color     = '#fbbf24'
    PRINT_INFO.classList.add('show')
  }

  // After 1.4s: show ticket printed + waiting for confirmation
  printAnimTimer = setTimeout(() => {
    if (PRINT_INFO) {
      PRINT_STATE_TITLE.textContent = 'Ticket Printed \u2713'
      PRINT_STATE_SUB.textContent   = 'Attendant Confirming'
      PRINT_STATE_DESC.textContent  = 'Please wait...'
      PRINT_LED_IND.style.background = 'rgba(34,197,94,0.15)'
      PRINT_LED_IND.style.borderColor = '#22c55e'
      PRINT_LED_IND.style.animation  = 'none'
      PRINT_STATE_ICON.className     = 'ti ti-check'
      PRINT_STATE_ICON.style.color     = '#4ade80'
    }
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
  }, 3000)

  // Safety auto-close after 30 seconds if attendant never confirms
  printWaitTimer = setTimeout(() => {
    if (printPollInterval) clearInterval(printPollInterval)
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

  const overlayVisible = PRINT_INFO && PRINT_INFO.classList.contains('show')
  // Keep overlay on screen long enough to be visible (at least 5 seconds)
  const showMs = Math.max(gateMs, 5000)

  if (PRINT_INFO) {
    if (overlayVisible) {
      // Overlay was in "Waiting" state — attendant just confirmed, switch to gate-open
      PRINT_STATE_TITLE.textContent = 'Gate Opening...'
      PRINT_STATE_SUB.textContent   = 'Please proceed'
      PRINT_STATE_DESC.textContent  = ''
      PRINT_LED_IND.style.background = 'rgba(34,197,94,0.18)'
      PRINT_LED_IND.style.borderColor = '#22c55e'
      PRINT_LED_IND.style.animation  = 'none'
      PRINT_STATE_ICON.className = 'ti ti-door-enter'
      PRINT_STATE_ICON.style.color = '#4ade80'
    } else {
      // No prior Print event (backend sent only Print+GateOpen)
      // Show brief confirmation screen before opening
      TAP_CARD.classList.add('printing')
      TAP_CARD.classList.remove('success','error','expired','already-parked')
      PRINT_STATE_TITLE.textContent = 'Ticket Printed \u2713'
      PRINT_STATE_SUB.textContent   = 'Gate opening — please proceed'
      PRINT_STATE_DESC.textContent  = ''
      PRINT_LED_IND.style.background = 'rgba(34,197,94,0.15)'
      PRINT_LED_IND.style.borderColor = '#22c55e'
      PRINT_LED_IND.style.animation  = 'none'
      PRINT_STATE_ICON.className = 'ti ti-door-enter'
      PRINT_STATE_ICON.style.color = '#4ade80'
      PRINT_INFO.classList.add('show')
    }
  }

  // Open the barrier
  setBarrier(true)

  // Close overlay and barrier after showMs
  resetTimer = setTimeout(() => {
    setBarrier(false)
    resetTapCard()
  }, showMs)
}

/* ── SSE dispatcher ── */
function dispatch(d){
  const at   = (d.actionType || d.ActionType || d.type || '').toLowerCase()
  const type = (d.type || '').toLowerCase()
  const trigger = (d.ActionTrigger || d.actionTrigger || '').toLowerCase()

  // Handle real-time slot count updates from either gate
  if (type === 'slotupdate' || type === 'slotUpdate') {
    const numEl = document.getElementById('slots-available')
    if (numEl) {
      const free = d.available
      numEl.textContent = free
      numEl.className = 'slots-number' + (free === 0 ? ' full' : free <= 2 ? ' low' : '')
    }
    return
  }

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
            cap_val = get_ci(ticket_config_cache, "Capacity")
            capacity = int(cap_val) if cap_val is not None else 100
        except (ValueError, TypeError):
            capacity = 100

        try:
            r = requests.get("http://192.168.1.100:5050/api/ParkingAction/device/1", timeout=5)
            actions = r.json() if r.ok else []

            # Update shared cache used by /api/parking-action/status (avoids live HTTP there)
            with cached_parking_actions_lock:
                cached_parking_actions = actions

            occupied = 0
            for a in actions:
                in_val = get_ci(a, "inAction")
                out_val = get_ci(a, "outAction")
                if is_valid_action_str(in_val) and not is_valid_action_str(out_val):
                    occupied += 1

            # Only update if we haven't received a highly-accurate instant SSE slot update in the last 5 seconds
            if time.time() - cached_available_slots.get("last_sse_update", 0) > 5:
                cached_available_slots = {"available": max(0, capacity - occupied), "capacity": capacity}
        except Exception as ex:
            print(f"[slots] fetch failed: {ex}")

        time.sleep(20)   # Was 5 s — cuts polling from 12×/min to 3×/min on ARM

def sse_relay():
    global cached_available_slots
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
                                at = (d.get('actionType') or d.get('ActionType') or d.get('type') or '').lower()

                                # Real-time Slot updates based on entry/exit gate operations
                                if 'gateopen' in at or 'gate_open' in at:
                                    capacity = cached_available_slots.get("capacity", 100)
                                    current_avail = cached_available_slots.get("available", 100)
                                    event_serial_upper = event_serial.upper()
                                    if event_serial_upper == "2043A814964F": # Entry Gate
                                        new_avail = max(0, current_avail - 1)
                                    elif event_serial_upper == "ECC9FF14C76F": # Exit Gate
                                        new_avail = min(capacity, current_avail + 1)
                                    else:
                                        new_avail = current_avail
                                    
                                    if new_avail != current_avail or "last_sse_update" not in cached_available_slots:
                                        cached_available_slots["available"] = new_avail
                                        cached_available_slots["last_sse_update"] = time.time()
                                        broadcast(json.dumps({'type': 'slotUpdate', 'available': new_avail}))

                                if device_serial_no and event_serial and event_serial != device_serial_no:
                                    continue

                                # Forward any card/gate/print event for this device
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
                c_no = get_ci(a, "cardNo") or ""
                if c_no == card_no:
                    in_a = get_ci(a, "inAction")
                    out_a = get_ci(a, "outAction")
                    # Ignore rejection/warning records (which have no InAction and are never updated with an OutAction).
                    # Only check the most recent actual entry record to determine if they are inside.
                    if is_valid_action_str(in_a):
                        if not is_valid_action_str(out_a):
                            return jsonify({
                                "status": "already-parked",
                                "owner": get_ci(a, "ownerName") or "Registered Card",
                                "plateNo": get_ci(a, "plateNo") or "—"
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
        card = next((c for c in items if get_ci(c, "cardNo") == card_no), None)
        if not card:
            return jsonify({"status": "unregistered"})
        # Check IsActive
        is_active = get_ci(card, "isActive")
        if is_active is not None and not is_active:
            return jsonify({"status": "unregistered"})
        # Check expiry: expired if ExpiryDate is today OR before today
        expiry_str = get_ci(card, "expiryDate") or ""
        if expiry_str:
            try:
                expiry_dt = datetime.datetime.fromisoformat(expiry_str.replace("Z", ""))
                if expiry_dt.date() <= datetime.date.today():
                    return jsonify({"status": "expired", "expiry": expiry_str, "owner": get_ci(card, "ownerName")})
            except Exception:
                pass
        return jsonify({"status": "valid", "owner": get_ci(card, "ownerName"), "plateNo": get_ci(card, "plateNo"), "cardType": get_ci(card, "cardType")})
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
        action = next((a for a in actions if get_ci(a, "id") == action_id), None)
        if action:
            return jsonify({"actionType": get_ci(action, "actionType") or ""})

    # Fallback: most recent print action matching this card / serial
    for a in actions:
        c_no = get_ci(a, "cardNo") or ""
        s_no = get_ci(a, "serialNo") or ""
        at  = (get_ci(a, "actionType") or "").lower()
        if "print" in at and (not serial_no or s_no == serial_no):
            if not card_no or c_no == card_no:
                return jsonify({"actionType": get_ci(a, "actionType") or ""})

    return jsonify({"actionType": ""})

@app.route('/api/ParkingAction', methods=['POST'])
def parking_action():
    data = request.get_json(force=True, silent=True) or {}
    event_serial = get_ci(data, "serialNo") or ""
    if device_serial_no and event_serial and event_serial != device_serial_no:
        print(f"[post-check] Ignoring POST event from different device serial: {event_serial}")
        return jsonify({'logged': False, 'reason': 'device mismatch'}), 200

    action_type = get_ci(data, "actionType") or "CardTap"
    at_lower = action_type.lower()

    if 'print' in at_lower and 'gate' in at_lower:
        event_type = 'printTicket'
    elif 'print' in at_lower:
        event_type = 'printTicket'
    else:
        event_type = 'cardTap'

    payload_dict = {
        'type':       event_type,
        'serialNo':   event_serial,
        'actionType': action_type,
        'cardNo':     get_ci(data, "cardNo") or "",
        'ownerName':  get_ci(data, "ownerName") or "",
        'plateNo':    get_ci(data, "plateNo") or "",
        'cardType':   get_ci(data, "cardType") or "",
        'reader':     get_ci(data, "reader") or 0,
    }
    for k, v in data.items():
        payload_dict[k] = v
        payload_dict[k.lower()] = v

    payload = json.dumps(payload_dict)
    broadcast(payload)
    return jsonify({'logged': True})

_startup_done = False
_startup_lock = threading.Lock()

def _startup():
    """Initialize background threads.
    Called by gunicorn post_fork hook (see gunicorn_config.py), __main__, or first request.
    """
    global _startup_done
    if _startup_done:
        return
    with _startup_lock:
        if _startup_done:
            return
        _startup_done = True
        init_device_serial()
        threading.Thread(target=sse_relay,             daemon=True).start()
        threading.Thread(target=fetch_ticket_config,   daemon=True).start()
        threading.Thread(target=fetch_parking_actions, daemon=True).start()

@app.before_request
def startup_on_first_request():
    _startup()

if __name__ == '__main__':
    _startup()
    app.run(host='0.0.0.0', port=5000, threaded=True)