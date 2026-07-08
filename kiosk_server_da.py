import os, json, threading, time, requests, gc
from flask import Flask, request, jsonify, render_template_string
from flask_socketio import SocketIO

# Enable garbage collection and set aggressive thresholds for low memory
gc.enable()
gc.set_threshold(700, 10, 10)

app = Flask(__name__)
socketio = SocketIO(app, async_mode='threading', cors_allowed_origins="*", logger=False, engineio_logger=False)

ASP_NET_SSE = os.getenv('ASP_NET_SSE', "http://192.168.1.100:5050/api/Events/stream")
TICKET_CONFIG_URL = os.getenv('TICKET_CONFIG_URL', "http://192.168.1.100:5050/api/TicketConfig/dict")
PARKING_ACTION_URL = os.getenv('PARKING_ACTION_URL', "http://192.168.1.100:5050/api/ParkingAction/device")
DEVICE_NO = int(os.getenv('DEVICE_NO', 1))
POLL_INTERVAL = int(os.getenv('POLL_INTERVAL', 2))  # seconds between checks

ticket_config_cache = {
    "ParkingName": "SPAZE PARKING",
    "CenterText": "WELCOME TO MEGALAND",
    "Capacity": "100"
}

backend_online = False
_last_config_hash = None
_last_processed_id = 0  # Track the last event id we processed

def fetch_ticket_config():
    global ticket_config_cache, _last_config_hash
    while True:
        try:
            r = requests.get(TICKET_CONFIG_URL, timeout=5)
            if r.ok:
                new_config = r.json()
                # Only update cache if config actually changed (saves memory churn)
                config_str = json.dumps(new_config, sort_keys=True)
                config_hash = hash(config_str)
                if config_hash != _last_config_hash:
                    ticket_config_cache = new_config
                    _last_config_hash = config_hash
        except Exception as ex:
            print(f"[config] fetch failed: {ex}")
        # Run garbage collection periodically
        gc.collect()
        time.sleep(60)  # Reduced polling frequency from 30s to 60s

def process_event(event):
    # Helper to process a single event and emit to SocketIO
    action_type = event.get('actionType', '')
    at_lower = action_type.lower()
    
    if 'print' in at_lower and 'gate' in at_lower:
        event_type = 'printTicket'
    elif 'print' in at_lower:
        event_type = 'printTicket'
    else:
        event_type = 'cardTap'
        
    payload = {
        'type': event_type,
        'serialNo': event.get('serialNo', ''),
        'actionType': action_type,
        'cardNo': event.get('cardNo', ''),
        'ownerName': event.get('ownerName', ''),
        'plateNo': event.get('plateNo', ''),
        'reader': event.get('reader', 0),
    }
    
    socketio.emit('kiosk_event', payload)


def poll_parking_actions():
    global _last_processed_id, backend_online
    session = requests.Session()
    while True:
        try:
            url = f"{PARKING_ACTION_URL}/{DEVICE_NO}?top=50"
            r = session.get(url, timeout=5)
            if r.ok:
                if not backend_online:
                    backend_online = True
                    socketio.emit('backend_status', {'status': 'online'})
                
                events = r.json()
                # Process events in order (newest last, but we want oldest unprocessed first)
                # Sort events by id ascending
                sorted_events = sorted(events, key=lambda x: x['id'])
                
                for event in sorted_events:
                    event_id = event.get('id', 0)
                    if event_id > _last_processed_id:
                        process_event(event)
                        _last_processed_id = event_id
            
            gc.collect()
        except Exception as ex:
            if backend_online:
                backend_online = False
                socketio.emit('backend_status', {'status': 'offline'})
            print(f"[poll] Failed: {ex}")
            gc.collect()
        time.sleep(POLL_INTERVAL)


def sse_relay():
    global backend_online
    backoff = 1
    # Use a session to reuse connections (reduces overhead)
    session = requests.Session()
    while True:
        try:
            print("[relay] Connecting to ASP.NET SSE...")
            with session.get(ASP_NET_SSE, stream=True, timeout=None) as r:
                print("[relay] Connected!")
                if not backend_online:
                    backend_online = True
                    socketio.emit('backend_status', {'status': 'online'})
                backoff = 1
                for line in r.iter_lines(chunk_size=128):  # Smaller chunk size
                    if line:
                        decoded = line.decode('utf-8', errors='replace') if isinstance(line, bytes) else line
                        if decoded.startswith('data:'):
                            js = decoded[5:].strip()
                            try:
                                d = json.loads(js)
                                if d.get('type') in ('cardTap','printTicket'):
                                    socketio.emit('kiosk_event', d)
                            except Exception:
                                pass
                            # Periodic garbage collection
                            gc.collect()
        except Exception as ex:
            if backend_online:
                backend_online = False
                socketio.emit('backend_status', {'status': 'offline'})
            print(f"[relay] Disconnected: {ex} — retry in {backoff}s")
            gc.collect()  # Clean up after errors
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)

KIOSK_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<title>SPAZE Parking System</title>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/tabler-icons/3.1.0/iconfont/tabler-icons.min.css">
<style>
:root {
  --bg-primary: #050a14;
  --bg-glass: rgba(15, 23, 42, 0.65);
  --border-glass: rgba(59, 130, 246, 0.15);
  --text-primary: #f8fafc;
  --text-muted: #64748b;
  --accent: #3b82f6;
  --success: #10b981;
  --danger: #ef4444;
  --warning: #f59e0b;
}

*{margin:0;padding:0;box-sizing:border-box;-webkit-tap-highlight-color:transparent;}
html,body{width:100%;height:100%;overflow:hidden;background:var(--bg-primary);font-family:'Inter',sans-serif;}
body{
  display:flex;
  flex-direction:column;
  background: radial-gradient(circle at 50% 0%, #11203f 0%, var(--bg-primary) 60%);
}
.mono{font-family:'JetBrains Mono',monospace;}

/* Lightweight Topbar */
.topbar {
  background: rgba(15, 23, 42, 0.95);
  border-bottom: 1px solid var(--border-glass);
  padding: 16px 32px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-shrink: 0;
  z-index: 10;
}
.logo-wrap{display:flex;align-items:center;gap:16px;flex-shrink:0;margin-left:8px;}
.logo-icon{width:56px;height:56px;border-radius:14px;display:flex;align-items:center;justify-content:center;
  background: rgba(15, 23, 42, 0.9);
  border: 1px solid rgba(59,130,246,0.3);
}
.logo-icon svg{width:38px;height:38px;}
.logo-title{font-size:28px;font-weight:800;color:var(--text-primary);letter-spacing:-.3px;white-space:nowrap;}
.logo-title span{color:var(--accent);}
.logo-sub{display:flex;align-items:center;gap:6px;margin-top:3px;}
.logo-sub-dot{width:5px;height:5px;border-radius:50%;background:var(--accent);}
.logo-sub-txt{font-size:12px;color:var(--text-muted);letter-spacing:1.8px;text-transform:uppercase;font-weight:700;}

.topbar-right{display:flex;align-items:center;gap:18px;flex-shrink:0;}
.status-pill{display:flex;align-items:center;gap:7px;border-radius:20px;padding:7px 16px;font-size:11px;font-weight:700;letter-spacing:1px;white-space:nowrap;}
.status-pill.online{background:rgba(16,185,129,.15);border:1px solid rgba(16,185,129,.35);color:#34d399;}
.status-pill.offline{background:rgba(239,68,68,.15);border:1px solid rgba(239,68,68,.35);color:#f87171;}
.status-dot{width:7px;height:7px;border-radius:50%;flex-shrink:0;}
.status-pill.online .status-dot{background:#10b981;}
.status-pill.offline .status-dot{background:#ef4444;}

.top-datetime{display:flex;flex-direction:column;align-items:flex-end;gap:1px;}
.top-clock{font-size:23px;font-weight:700;color:var(--text-primary);font-variant-numeric:tabular-nums;line-height:1;}
.top-clock.mono{letter-spacing:.5px;}
.top-date{font-size:11px;color:var(--text-muted);font-weight:600;margin-top:3px;}

.body{display:flex;flex:1;min-height:0;overflow:hidden;}
.sidebar{width:320px;flex-shrink:0;padding:24px;display:flex;flex-direction:column;gap:20px;overflow:hidden; border-right: 1px solid var(--border-glass); background: rgba(10, 15, 28, 0.9);}
.hero-panel {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  padding: 32px 40px 0 40px; /* Removed bottom padding for seamless road flow */
  gap: 16px;
  overflow: hidden;
  position: relative;
  
  /* Premium Indoor Parking Garage Background for the entire panel */
  background: 
    /* Neon light tube glows */
    radial-gradient(circle at 15% 15%, rgba(6, 182, 212, 0.12) 0%, transparent 40%),
    radial-gradient(circle at 85% 15%, rgba(6, 182, 212, 0.12) 0%, transparent 40%),
    /* Core spotlight behind the stage */
    radial-gradient(circle at 50% 55%, rgba(6, 182, 212, 0.15) 0%, transparent 60%),
    /* Horizontal concrete panel seams */
    linear-gradient(to bottom, transparent 0%, transparent 140px, rgba(255, 255, 255, 0.015) 140px, rgba(255, 255, 255, 0.015) 142px, transparent 142px, transparent 290px, rgba(255, 255, 255, 0.015) 290px, rgba(255, 255, 255, 0.015) 292px, transparent 292px, transparent 480px, rgba(255, 255, 255, 0.015) 480px, rgba(255, 255, 255, 0.015) 482px, transparent 482px),
    /* Ceiling concrete beam structure */
    linear-gradient(to bottom, #050913 0%, #050913 50px, #0e172a 50px, #0e172a 65px, #060b13 65px, #0b1222 70%, #111c30 100%);
  border-left: 1px solid var(--border-glass);
}
.hero-panel-light-left {
  position: absolute;
  top: 55px;
  left: 8%;
  width: 150px;
  height: 4px;
  background: #e0f7fa;
  border-radius: 2px;
  opacity: 0.6;
  pointer-events: none;
  z-index: 2;
}
.hero-panel-light-right {
  position: absolute;
  top: 55px;
  right: 8%;
  width: 150px;
  height: 4px;
  background: #e0f7fa;
  border-radius: 2px;
  opacity: 0.6;
  pointer-events: none;
  z-index: 2;
}
.barrier-lbl, .welcome-banner, .barrier-stage {
  position: relative;
  z-index: 5;
}

.section-label{font-size:10px;font-weight:700;color:var(--text-muted);letter-spacing:2.5px;text-transform:uppercase;margin-bottom:12px;display:flex;align-items:center;gap:7px;}
.section-label i{font-size:14px;color:var(--accent);}

/* Lightweight Cards */
.glass-card {
  background: rgba(17, 24, 39, 0.95);
  border: 1px solid rgba(255, 255, 255, 0.05);
  border-radius: 20px;
}

.slots-card{padding:20px 20px 18px;flex-shrink:0;}
.slots-hero{display:flex;flex-direction:column;align-items:center;padding:6px 0 4px;gap:4px;position:relative;}
.slots-number{font-size:56px;font-weight:800;line-height:1;color:#34d399;font-variant-numeric:tabular-nums;letter-spacing:-1px;}
.slots-number.low{color:var(--warning);}
.slots-number.full{color:var(--danger);}
.slots-label{font-size:11px;font-weight:700;letter-spacing:2px;color:var(--text-muted);text-transform:uppercase;margin-top:6px;}
.slots-sub{font-size:11px;color:#48597d;font-weight:600;margin-top:2px;}
.slots-bar{width:100%;height:8px;border-radius:4px;background:rgba(255,255,255,0.05);overflow:hidden;margin-top:16px;}
.slots-bar-fill{height:100%;border-radius:4px;background:var(--success);}
.legend{display:flex;gap:18px;margin-top:16px;justify-content:center;}
.leg-item{display:flex;align-items:center;gap:6px;font-size:12px;color:var(--text-muted);font-weight:600;}
.leg-dot{width:8px;height:8px;border-radius:50%;flex-shrink:0;}

/* TAP CARD */
.tap-card{padding:24px;text-align:center;display:flex;flex-direction:column;align-items:center;gap:16px;flex:1;justify-content:center;min-height:0;position:relative;overflow:hidden;}
.tap-ring{width:72px;height:72px;border-radius:50%;border:2px solid rgba(59,130,246,0.3);background:rgba(59,130,246,.05);display:flex;align-items:center;justify-content:center;flex-shrink:0;}
.tap-ring i{font-size:32px;color:var(--accent);}
.tap-title{font-size:16px;font-weight:700;color:var(--text-primary);}
.tap-sub{font-size:12px;color:var(--text-muted);font-weight:500;line-height:1.5;}
.tap-pulse{display:none;}

/* SUCCESS STATE */
.tap-card.success {border-color: rgba(16,185,129,0.4); background: rgba(16,185,129,0.05);}
.tap-card.success .tap-ring{border-color:#10b981;background:rgba(16,185,129,.15);}
.tap-card.success .tap-ring i{color:#34d399;}
.tap-card.success .tap-title{color:#34d399;}
@keyframes ring-pulse{0%{transform:scale(1);}50%{transform:scale(1.15);}100%{transform:scale(1);}}

/* CARD INFO BOX */
.card-info{
  position:absolute;inset:0;
  background:rgba(5,10,20,0.98);
  display:flex;flex-direction:column;align-items:center;justify-content:center;
  gap:12px;padding:24px;
  opacity:0;pointer-events:none;
  transition:opacity 0.2s ease, transform 0.2s ease;
  transform: scale(0.98);
}
.card-info.show{opacity:1; transform: scale(1);}
.card-check{width:64px;height:64px;border-radius:50%;background:rgba(16,185,129,.15);border:2px solid #10b981;display:flex;align-items:center;justify-content:center;}
.card-check i{font-size:32px;color:#34d399;}
.card-name{font-size:18px;font-weight:800;color:var(--text-primary);text-align:center;}
.card-plate{font-size:14px;font-weight:700;color:#60a5fa;letter-spacing:2px;background:rgba(59,130,246,0.1);border:1px solid rgba(59,130,246,0.3);border-radius:10px;padding:6px 16px;}
.card-no{font-size:11px;color:var(--text-muted);font-family:'JetBrains Mono',monospace;}

/* PRINT STATE */
.tap-card.printing {border-color: rgba(245,158,11,0.4); background: rgba(245,158,11,0.05);}
.tap-card.printing .tap-ring{border-color:var(--warning);background:rgba(245,158,11,.15);}
.tap-card.printing .tap-ring i{color:#fbbf24;}
.tap-card.printing .tap-title{color:#fbbf24;}

/* Hero Area */
.barrier-lbl{font-size:13px;font-weight:700;color:var(--text-muted);letter-spacing:3px;text-transform:uppercase;text-align:center;display:flex;align-items:center;gap:8px;}
.barrier-lbl i{font-size:16px;color:var(--accent);}

.welcome-banner{
  opacity: 1;
  visibility: visible;
  transition: opacity 0.4s cubic-bezier(0.4, 0, 0.2, 1), transform 0.4s cubic-bezier(0.4, 0, 0.2, 1), visibility 0.4s;
}
.welcome-banner.hidden{
  opacity: 0;
  visibility: hidden;
  pointer-events: none;
  transform: translateY(-20px);
}
.welcome-banner-label{font-size:9px;font-weight:700;fill:#38bdf8;letter-spacing:3px;text-transform:uppercase;}
.welcome-banner-text{font-size:14px;font-weight:900;fill:var(--text-primary);letter-spacing:1px;}

.barrier-stage{
  width:100%;
  flex:1;
  display:flex;
  align-items:flex-end; /* Align SVG flush to bottom */
  justify-content:center;
  position: relative;
  margin-bottom: 0;
}
.barrier-stage svg{
  width:100%;
  height:100%;
  overflow: visible;
  display: block;
}

.footer{background:rgba(15, 23, 42, 0.95);border-top:1px solid var(--border-glass);padding:10px 32px;display:flex;align-items:center;justify-content:space-between;flex-shrink:0;z-index: 10;}
.footer-txt{font-size:11px;color:var(--text-muted);font-family:'JetBrains Mono',monospace;font-weight:500;}

/* Print Overlay (Lightweight) */
.print-overlay {
  position:absolute;inset:0;
  background:rgba(2, 6, 23, 0.98);
  display:none;align-items:center;justify-content:center;z-index:50;
}
.print-modal {
  background: rgba(15,23,42,0.95);
  border:1px solid rgba(255,255,255,0.1);
  border-radius:24px;
  padding:40px 50px;
  display:flex;flex-direction:column;align-items:center;gap:20px;
  min-width:300px;text-align:center;
}

/* Custom Pulsing LED Glows (DISABLED) */
.led-red-pulse, .led-green-pulse {
  opacity: 1;
}
.tesla-wheel.spinning {
  /* No animation */
}
#car-group {
  opacity: 0;
  transform: translateX(450px);
}

/* Simplified background (no heavy flicker animation) */
.ceiling-neon {
  opacity: 0.7;
}
.bg-glow {
  opacity: 0.7;
}

@media (max-width: 900px), (max-height: 500px) {
  .topbar {
    padding: 8px 16px;
  }
  .logo-wrap {
    gap: 8px;
    margin-left: 0;
  }
  .logo-icon {
    width: 36px;
    height: 36px;
    border-radius: 8px;
  }
  .logo-icon svg {
    width: 24px;
    height: 24px;
  }
  .logo-title {
    font-size: 20px;
  }
  .logo-sub {
    margin-top: 1px;
    gap: 4px;
  }
  .logo-sub-txt {
    font-size: 10px;
    letter-spacing: 1px;
  }
  .top-clock {
    font-size: 18px;
  }
  .top-date {
    font-size: 10px;
    margin-top: 1px;
  }
  .sidebar {
    width: 180px;
    padding: 10px;
    gap: 8px;
  }
  .slots-card {
    padding: 10px;
  }
  .slots-number {
    font-size: 32px;
  }
  .slots-label {
    font-size: 10px;
    letter-spacing: 1px;
  }
  .slots-sub {
    font-size: 9px;
  }
  .slots-hero {
    padding: 0;
    gap: 2px;
  }
  .slots-bar {
    margin-top: 8px;
    height: 6px;
  }
  .legend {
    margin-top: 8px;
    gap: 10px;
  }
  .leg-item {
    font-size: 10px;
    gap: 4px;
  }
  .tap-card {
    padding: 12px;
    gap: 8px;
  }
  .tap-ring {
    width: 48px;
    height: 48px;
  }
  .tap-ring i {
    font-size: 22px;
  }
  .tap-title {
    font-size: 13px;
  }
  .tap-sub {
    font-size: 11px;
  }
  .card-check {
    width: 48px;
    height: 48px;
  }
  .card-check i {
    font-size: 24px;
  }
  .card-name {
    font-size: 14px;
  }
  .card-plate {
    font-size: 12px;
    padding: 4px 10px;
  }
  .footer {
    padding: 6px 16px;
  }
  .footer-txt {
    font-size: 9px;
  }
  .hero-panel {
    padding: 8px 8px 0 8px;
  }
  .hero-panel-light-left {
    display: none;
  }
  .hero-panel-light-right {
    top: 25px;
    width: 100px;
  }
}

</style>
</head>
<body>

<div class="topbar">
  <div class="logo-wrap">
    <div class="logo-icon">
      <svg viewBox="0 0 100 100" fill="none" xmlns="http://www.w3.org/2000/svg">
        <polygon points="58,4 96,4 96,42 62,76 62,50 34,50" fill="#3b82f6"/>
        <polygon points="42,96 4,96 4,58 38,24 38,50 66,50" fill="#60a5fa"/>
      </svg>
    </div>
    <div>
      <div class="logo-title">SPAZE <span>Parking</span></div>
      <div class="logo-sub"><div class="logo-sub-dot"></div><div class="logo-sub-txt">Entry Gate 1</div></div>
    </div>
  </div>
  <div class="topbar-right">
    <div class="status-pill offline" id="net-pill"><div class="status-dot"></div><span id="net-txt">CONNECTING</span></div>
    <div class="top-datetime">
      <div class="top-clock mono" id="clk">--:--:--</div>
      <div class="top-date" id="dte">---</div>
    </div>
  </div>
</div>

<div class="body">
  <div class="sidebar">
    <div class="glass-card slots-card">
      <div class="section-label"><i class="ti ti-square-rounded-letter-p"></i>parking slots</div>
      <div class="slots-hero">
        <div class="slots-number" id="slots-available">--</div>
        <div class="slots-label">Available Slots</div>
        <div class="slots-sub" id="slots-sub">loading...</div>
      </div>
      <div class="slots-bar"><div class="slots-bar-fill" id="slots-bar-fill" style="width:0%"></div></div>
      <div class="legend">
        <div class="leg-item"><div class="leg-dot" style="background:var(--success)"></div><span id="free-count">Free (--)</span></div>
        <div class="leg-item"><div class="leg-dot" style="background:var(--danger)"></div><span id="taken-count">Taken (--)</span></div>
      </div>
    </div>

    <!-- TAP CARD with card-info overlay -->
    <div class="glass-card tap-card" id="tap-card">
      <!-- default state -->
      <div class="tap-ring" id="tap-ring"><i class="ti ti-credit-card" id="tap-icon"></i></div>
      <div class="tap-title" id="tap-title">Tap Your Card to Enter</div>
      <div class="tap-sub" id="tap-sub">Hold your RFID card near the reader</div>
      <div class="tap-pulse"><div class="tap-pulse-inner"></div></div>

      <!-- card info overlay (green success) -->
      <div class="card-info" id="card-info">
        <div class="card-check"><i class="ti ti-check"></i></div>
        <div class="card-name" id="card-name">—</div>
        <div class="card-plate" id="card-plate">—</div>
        <div class="card-no" id="card-no">—</div>
      </div>
    </div>
  </div>

  <div class="hero-panel">
    <!-- Ceiling fluorescent lights for the entire hero panel -->
    <div class="hero-panel-light-left"></div>
    <div class="hero-panel-light-right"></div>
    <!-- print overlay -->
    <div class="print-overlay" id="print-overlay">
      <div class="print-modal">
        <div style="width:88px;height:88px;border-radius:50%;background:rgba(251,191,36,.12);border:2px solid rgba(251,191,36,.4);display:flex;align-items:center;justify-content:center;box-shadow: 0 0 30px rgba(251,191,36,0.2) inset;">
          <i class="ti ti-printer" id="print-icon" style="font-size:40px;color:#fbbf24; filter: drop-shadow(0 0 8px rgba(251,191,36,0.6));"></i>
        </div>
        <div id="print-title" style="font-size:20px;font-weight:800;color:var(--text-primary);">Printing ticket...</div>
        <div id="print-sub" style="font-size:13px;color:var(--text-muted);font-weight:600;">Please wait</div>
        <div id="print-led" style="width:12px;height:12px;border-radius:50%;background:#fbbf24;animation:blink 1s infinite; box-shadow: 0 0 10px #fbbf24;"></div>
      </div>
    </div>





    <div class="barrier-stage">
      <svg id="barrier-svg" viewBox="0 0 640 400" preserveAspectRatio="xMidYMax meet">
        <defs>
          <!-- Warning hazard stripes pattern for concrete pillars -->
          <pattern id="hazardStripe" width="30" height="30" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
            <rect width="30" height="30" fill="#fbbf24"/>
            <rect width="15" height="30" fill="#111827"/>
          </pattern>
          <!-- Barrier stripe pattern -->
          <pattern id="bstripe" width="20" height="20" patternUnits="userSpaceOnUse" patternTransform="rotate(0)">
            <rect width="20" height="20" fill="#dc2626"/>
            <rect width="10" height="20" fill="#fef2f2" opacity="0.95"/>
          </pattern>
          <pattern id="bstripe-glow" width="20" height="20" patternUnits="userSpaceOnUse">
            <rect width="20" height="20" fill="#fbbf24"/>
            <rect width="10" height="20" fill="#fff" opacity="0.9"/>
          </pattern>

          <!-- Tesla body paint: Multi-Coat Pearl White -->
          <linearGradient id="teslaBodyGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#ffffff"/>
            <stop offset="25%" stop-color="#f8fafc"/>
            <stop offset="60%" stop-color="#cbd5e1"/>
            <stop offset="100%" stop-color="#94a3b8"/>
          </linearGradient>
          <linearGradient id="teslaRoofGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#1e293b"/>
            <stop offset="100%" stop-color="#020617"/>
          </linearGradient>
          <!-- Panoramic Glass (Sleek dark tint with sky reflections) -->
          <linearGradient id="teslaGlassGrad" x1="0" y1="0" x2="1" y2="1">
            <stop offset="0%"  stop-color="#1e293b" stop-opacity="0.95"/>
            <stop offset="40%" stop-color="#0f172a" stop-opacity="0.95"/>
            <stop offset="100%" stop-color="#020617" stop-opacity="0.98"/>
          </linearGradient>
          <!-- Tesla LED DRL (Daytime Running Light) -->
          <linearGradient id="teslaDrlGrad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0%"  stop-color="#fff" stop-opacity="0"/>
            <stop offset="30%" stop-color="#f8fafc"/>
            <stop offset="100%" stop-color="#e2e8f0"/>
          </linearGradient>
          <radialGradient id="teslaHeadlightGrad" cx="50%" cy="40%" r="60%">
            <stop offset="0%"  stop-color="#fefce8"/>
            <stop offset="50%" stop-color="#fef9c3"/>
            <stop offset="100%" stop-color="#ca8a04"/>
          </radialGradient>
          <!-- Headlight beam glow -->
          <radialGradient id="beamGlow" cx="50%" cy="50%" r="50%">
            <stop offset="0%"  stop-color="#fefce8" stop-opacity="0.5"/>
            <stop offset="100%" stop-color="#fefce8" stop-opacity="0"/>
          </radialGradient>
          <!-- Headlight Beam (shining forward left) -->
          <linearGradient id="headlightBeamLeft" x1="1" y1="0.5" x2="0" y2="0.5">
            <stop offset="0%" stop-color="#3b82f6" stop-opacity="0.5"/>
            <stop offset="20%" stop-color="#60a5fa" stop-opacity="0.3"/>
            <stop offset="100%" stop-color="#60a5fa" stop-opacity="0"/>
          </linearGradient>
          <linearGradient id="teslaBumperGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#334155"/>
            <stop offset="100%" stop-color="#0f172a"/>
          </linearGradient>
          <linearGradient id="chromeGrad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0%"  stop-color="#94a3b8"/>
            <stop offset="50%" stop-color="#f8fafc"/>
            <stop offset="100%" stop-color="#94a3b8"/>
          </linearGradient>
          <!-- Tesla aero wheel -->
          <radialGradient id="aeroWheelGrad" cx="40%" cy="35%" r="65%">
            <stop offset="0%"  stop-color="#475569"/>
            <stop offset="60%" stop-color="#1e293b"/>
            <stop offset="100%" stop-color="#020617"/>
          </radialGradient>
          <radialGradient id="aeroHubGrad" cx="38%" cy="30%" r="70%">
            <stop offset="0%"  stop-color="#e2e8f0"/>
            <stop offset="50%" stop-color="#94a3b8"/>
            <stop offset="100%" stop-color="#475569"/>
          </radialGradient>
          <filter id="softBlur" x="-50%" y="-50%" width="200%" height="200%">
            <feGaussianBlur stdDeviation="6"/>
          </filter>
          <filter id="headlightBlur" x="-100%" y="-100%" width="300%" height="300%">
            <feGaussianBlur stdDeviation="12"/>
          </filter>
          <!-- Barrier gate housing gradient -->
          <linearGradient id="gateHousingGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%"  stop-color="#334155"/>
            <stop offset="50%" stop-color="#1e293b"/>
            <stop offset="100%" stop-color="#0f172a"/>
          </linearGradient>
          <linearGradient id="gatePillarGrad" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0%"  stop-color="#334155"/>
            <stop offset="50%" stop-color="#475569"/>
            <stop offset="100%" stop-color="#334155"/>
          </linearGradient>
          <!-- Indoor parking background gradient -->
          <linearGradient id="garageBgGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stop-color="#060b13"/>
            <stop offset="60%" stop-color="#0b1222"/>
            <stop offset="100%" stop-color="#111c30"/>
          </linearGradient>
          <!-- Indoor ambient glow radial gradient -->
          <radialGradient id="garageBgGlow" cx="50%" cy="30%" r="60%">
            <stop offset="0%" stop-color="#06b6d4" stop-opacity="0.3"/>
            <stop offset="50%" stop-color="#0891b2" stop-opacity="0.08"/>
            <stop offset="100%" stop-color="#0f172a" stop-opacity="0"/>
          </radialGradient>
        </defs>

        <!-- Welcome Banner (Plain text, aligned to top left corner of hero section) -->
        <g id="welcome-banner" class="welcome-banner" style="transform-origin: 16px 20px;">
          <text id="welcome-banner-label" class="welcome-banner-label" x="16" y="15" text-anchor="start"></text>
          <text id="welcome-banner-text" class="welcome-banner-text" x="16" y="30" text-anchor="start">WELCOME TO MEGALAND</text>
        </g>

        <!-- ═══ INDOOR PARKING LOT BACKGROUND ═══ -->
        <!-- Background wall guidelines -->
        <line x1="-300" y1="180" x2="1060" y2="180" stroke="#1e293b" stroke-width="1.5" stroke-dasharray="12 8" opacity="0.3"/>
        <line x1="-300" y1="280" x2="1060" y2="280" stroke="#1e293b" stroke-width="2" opacity="0.4"/>

        <!-- Background concrete pillars (stretching ceiling-to-road, with hazard stripes) -->
        <!-- Pillar 1 (Left background) -->
        <g opacity="0.35">
          <!-- Pillar Concrete Shaft -->
          <rect x="250" y="0" width="70" height="340" fill="url(#gatePillarGrad)"/>
          <!-- Hazard Yellow-Black Warning Stripes -->
          <rect x="250" y="240" width="70" height="40" fill="url(#hazardStripe)" stroke="#0f172a" stroke-width="1"/>
          <!-- Pillar Label -->
          <rect x="260" y="70" width="50" height="24" rx="4" fill="#0f172a" stroke="#334155" stroke-width="1" opacity="0.8"/>
          <text x="285" y="86" fill="#94a3b8" font-size="11" font-family="JetBrains Mono,monospace" font-weight="800" text-anchor="middle">A-02</text>
        </g>
        <!-- Pillar 2 (Right background) -->
        <g opacity="0.35">
          <!-- Pillar Concrete Shaft -->
          <rect x="560" y="0" width="70" height="340" fill="url(#gatePillarGrad)"/>
          <!-- Hazard Yellow-Black Warning Stripes -->
          <rect x="560" y="240" width="70" height="40" fill="url(#hazardStripe)" stroke="#0f172a" stroke-width="1"/>
          <!-- Pillar Label -->
          <rect x="570" y="70" width="50" height="24" rx="4" fill="#0f172a" stroke="#334155" stroke-width="1" opacity="0.8"/>
          <text x="595" y="86" fill="#94a3b8" font-size="11" font-family="JetBrains Mono,monospace" font-weight="800" text-anchor="middle">A-03</text>
        </g>

        <!-- Hanging fluorescent lights with animated flicker (left one removed to clear welcome banner space) -->
        <line x1="260" y1="40" x2="380" y2="40" stroke="#e0f7fa" stroke-width="3" stroke-linecap="round" class="ceiling-neon"/>
        <line x1="460" y1="40" x2="580" y2="40" stroke="#e0f7fa" stroke-width="3" stroke-linecap="round" class="ceiling-neon"/>

        <!-- Background Parking Space occupancy indicator LEDs -->
        <circle cx="345" cy="50" r="4.5" fill="#10b981" style="filter: drop-shadow(0 0 5px #10b981); opacity: 0.8;"/>
        <circle cx="495" cy="50" r="4.5" fill="#ef4444" style="filter: drop-shadow(0 0 5px #ef4444); opacity: 0.8;"/>

        <!-- ═══ ROAD SURFACE ═══ -->
        <rect x="-300" y="340" width="1360" height="60" fill="#0f172a"/>
        <!-- road edge line -->
        <line x1="-300" y1="340" x2="1060" y2="340" stroke="#1e293b" stroke-width="2.5"/>
        <!-- center dashes (single dashed line spanning fullwidth) -->
        <line x1="-300" y1="370" x2="1060" y2="370" stroke="#475569" stroke-width="3" stroke-dasharray="16 16" opacity="0.6"/>
        <!-- subtle road texture -->
        <rect x="-300" y="342" width="1360" height="1" fill="#1e293b" opacity="0.4"/>

        <!-- ═══ TESLA MODEL 3 — SIDE PROFILE ═══ -->
        <!-- ═══ HYBRID PHOTOREALISTIC EV PROFILE (STATIC WHEELS) ═══ -->
        <g id="car-group">
          <!-- Ambient under-car ground shadow (moves with the car) -->
          <ellipse cx="420" cy="340" rx="170" ry="8" fill="#000" opacity="0.65" filter="url(#softBlur)"/>

          <!-- Headlight Beam (shining forward left) -->
          <polygon points="242,277 242,283 50,323 50,233" fill="url(#headlightBeamLeft)" opacity="0" id="headlight-beam" style="transition: opacity 0.4s ease; pointer-events: none;"/>

          <!-- Photorealistic BYD Seal Car Body Image (touching road at y=340) -->
          <image href="data:image/png;base64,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" x="240" y="223" width="360" height="117"/>
        </g>

        <!-- ═══ BARRIER GATE SYSTEM ═══ -->

        <!-- Sleek floating HUD for Gate Control (seamlessly integrated, no background box) -->
        <g id="gate-control-hud">
          <!-- Section Title -->
          <text x="100" y="79" fill="#94a3b8" font-size="11" font-family="Inter,sans-serif" font-weight="800" letter-spacing="1.5" text-anchor="middle">GATE CONTROL</text>
          <line x1="42" y1="90" x2="158" y2="90" stroke="#334155" stroke-width="1.5" stroke-dasharray="4 3"/>

          <!-- Status LED & Text -->
          <circle cx="64" cy="125" r="12" fill="#ef4444" id="box-led" style="filter: drop-shadow(0 0 10px #ef4444)"/>
          <text x="86" y="120" fill="#64748b" font-size="9" font-family="Inter,sans-serif" font-weight="700" letter-spacing="1">STATUS</text>
          <text x="86" y="136" fill="#f87171" font-size="13" font-family="Inter,sans-serif" font-weight="900" id="box-status-txt">CLOSED</text>

          <line x1="42" y1="155" x2="158" y2="155" stroke="#334155" stroke-width="1" opacity="0.4"/>

          <!-- Warning light -->
          <circle cx="64" cy="180" r="7" fill="#f59e0b" opacity="0.3" id="warning-light"/>
          <text x="82" y="183" fill="#64748b" font-size="9" font-family="Inter,sans-serif" font-weight="600" letter-spacing="0.5">WARNING</text>

          <!-- Power indicator -->
          <circle cx="64" cy="215" r="4.5" fill="#3b82f6" style="filter: drop-shadow(0 0 4px #3b82f6)"/>
          <text x="82" y="218" fill="#64748b" font-size="9" font-family="Inter,sans-serif" font-weight="600" letter-spacing="0.5">PWR LINK</text>

          <!-- System Status indicator -->
          <circle cx="64" cy="250" r="4.5" fill="#10b981" style="filter: drop-shadow(0 0 4px #10b981)"/>
          <text x="82" y="253" fill="#64748b" font-size="9" font-family="Inter,sans-serif" font-weight="600" letter-spacing="0.5">SYS OK</text>
          
          <line x1="42" y1="270" x2="158" y2="270" stroke="#334155" stroke-width="1" opacity="0.4"/>

          <!-- Device label -->
          <text x="100" y="290" fill="#475569" font-size="9" font-family="monospace" font-weight="700" letter-spacing="0.5" text-anchor="middle">SPAZE-GATE-01</text>
        </g>

        <!-- Gate pillar cabinet (stretched to connect with ceiling lighting area, y=60, height=280) -->
        <rect x="190" y="60" width="40" height="280" rx="10" fill="url(#gatePillarGrad)" stroke="#475569" stroke-width="1.5" style="filter: drop-shadow(0 10px 20px rgba(0,0,0,0.5))"/>
        <!-- Front glass inlay panel (stretched) -->
        <rect x="196" y="70" width="28" height="260" rx="6" fill="#0f172a" stroke="#1e293b" stroke-width="1"/>
        <!-- Vertical LED status stripe on cabinet (stretched) -->
        <rect x="208" y="80" width="4" height="240" rx="2" fill="#ef4444" id="cabinet-led" class="led-red-pulse" style="transition: fill 0.3s ease, filter 0.3s ease;"/>
        
        <!-- Warning beacon on top of stretched cabinet (moved down to cy=52) -->
        <circle cx="210" cy="52" r="7" fill="#f59e0b" opacity="0.4" id="beacon-light" style="filter: drop-shadow(0 0 6px #f59e0b)"/>

        <!-- ── BARRIER ARM ── -->
        <g id="barrier-arm" style="transform-origin:210px 100px; transform:rotate(0deg); transition:transform 1.0s cubic-bezier(0.25, 1.25, 0.5, 1)">
          <!-- arm shadow -->
          <rect x="210" y="93" width="400" height="16" rx="8" fill="#000" opacity="0.15" filter="url(#softBlur)"/>
          <!-- arm body -->
          <rect x="210" y="90" width="400" height="20" rx="10" fill="#1e293b" stroke="#475569" stroke-width="1.5"/>
          <!-- red-white stripe overlay -->
          <rect x="212" y="92" width="396" height="16" rx="8" fill="url(#bstripe)"/>
          <!-- Integrated arm LED light strip -->
          <line x1="230" y1="100" x2="588" y2="100" stroke="#ef4444" stroke-width="3" stroke-linecap="round" id="arm-led" class="led-red-pulse" style="transition: stroke 0.3s ease, filter 0.3s ease;"/>
          <!-- reflective end cap -->
          <circle cx="604" cy="100" r="10" fill="#ef4444" stroke="#020617" stroke-width="2"/>
          <circle cx="604" cy="100" r="4" fill="#fca5a5" opacity="0.6"/>
          <!-- pivot mechanism -->
          <circle cx="210" cy="100" r="18" fill="#334155" stroke="#475569" stroke-width="2" style="filter: drop-shadow(0 0 10px rgba(59,130,246,0.4))"/>
          <circle cx="210" cy="100" r="10" fill="#3b82f6" stroke="#2563eb" stroke-width="2"/>
          <circle cx="210" cy="100" r="4" fill="#1e293b"/>
        </g>

        <!-- Floor text -->
        <text x="480" y="388" fill="#475569" font-size="14" font-family="Inter,sans-serif" font-weight="800" text-anchor="middle" id="barrier-floor-txt" style="display: none;"></text>
      </svg>
    </div>
  </div>
</div>

<div class="footer">
  <div style="display:flex;gap:24px;">
    <span class="footer-txt" id="ft-device">DEVICE: SPAZE-01</span>
    <span class="footer-txt" id="ft-ip">IP: 192.168.1.130</span>
  </div>
  <span class="footer-txt">SPAZE PARKING SYSTEM V2.0</span>
</div>

<script src="https://cdn.socket.io/4.7.2/socket.io.min.js"></script>
<script>
const ARM           = document.getElementById('barrier-arm'),
      FLOOR_TXT     = document.getElementById('barrier-floor-txt'),
      BOX_LED       = document.getElementById('box-led'), // Null since control box is removed, handled safely
      BOX_ST        = document.getElementById('box-status-txt'), // Null since control box is removed, handled safely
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
      CAR_GROUP     = document.getElementById('car-group'),
      TAP_CARD      = document.getElementById('tap-card'),
      TAP_RING      = document.getElementById('tap-ring'),
      TAP_ICON      = document.getElementById('tap-icon'),
      TAP_TITLE     = document.getElementById('tap-title'),
      TAP_SUB       = document.getElementById('tap-sub'),
      CARD_INFO     = document.getElementById('card-info'),
      CARD_NAME     = document.getElementById('card-name'),
      CARD_PLATE    = document.getElementById('card-plate'),
      CARD_NO       = document.getElementById('card-no'),
      CABINET_LED   = document.getElementById('cabinet-led'),
      ARM_LED       = document.getElementById('arm-led'),
      HEADLIGHT_BM  = document.getElementById('headlight-beam'),
      warnLight     = document.getElementById('warning-light'),
      beacon        = document.getElementById('beacon-light')

const DAYS   = ['Sun','Mon','Tue','Wed','Thu','Fri','Sat']
const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec']
let resetTimer = null
let cardTimer  = null
let carTimer   = null
let driveTimer = null
let finishTimer = null
let totalCapacity = 100;
// Cache DOM elements once at startup
const slotsAvailableEl = document.getElementById('slots-available')
const slotsSubEl = document.getElementById('slots-sub')
const freeCountEl = document.getElementById('free-count')
const takenCountEl = document.getElementById('taken-count')
const slotsBarFillEl = document.getElementById('slots-bar-fill')
const wheels = document.querySelectorAll('.tesla-wheel')

function tick(){
  const n = new Date()
  CLK.textContent = n.toTimeString().slice(0,8)
  DTE.textContent = DAYS[n.getDay()]+', '+MONTHS[n.getMonth()]+' '+n.getDate()+' '+n.getFullYear()
}
setInterval(tick,1000); tick()

function updateSlots(capacity) {
  // Simulated slots logic based on capacity
  totalCapacity = parseInt(capacity) || 100;
  // Let's pretend 80% is taken
  const taken = Math.floor(totalCapacity * 0.8);
  const free = totalCapacity - taken;
  
  slotsAvailableEl.textContent = free
  slotsAvailableEl.className = 'slots-number' + (free === 0 ? ' full' : free <= 5 ? ' low' : '')
  slotsSubEl.textContent = 'out of ' + totalCapacity + ' total'
  freeCountEl.textContent = 'Free (' + free + ')'
  takenCountEl.textContent = 'Taken (' + taken + ')'
  
  const pct = Math.round((free / totalCapacity) * 100)
  slotsBarFillEl.style.width = pct + '%'
  slotsBarFillEl.style.background = free === 0 ? 'var(--danger)' : free <= 5 ? 'var(--warning)' : 'var(--success)'
}
updateSlots(100);

function applyTicketConfig(cfg){
  if (!cfg) return;
  WELCOME_TEXT.textContent = cfg.CenterText || 'WELCOME'
  if (cfg.Capacity) {
    updateSlots(cfg.Capacity);
  }
}

function loadTicketConfig(){
  fetch('/config').then(r=>r.json()).then(applyTicketConfig).catch(()=>{})
}
loadTicketConfig()
setInterval(loadTicketConfig, 60000)

/* ── RESET sidebar tap card to default ── */
function resetTapCard(){
  TAP_CARD.classList.remove('success','printing')
  TAP_ICON.className='ti ti-credit-card'
  TAP_TITLE.textContent='Tap Your Card to Enter'
  TAP_SUB.textContent='Hold your RFID card near the reader'
  CARD_INFO.classList.remove('show')
}

/* ── Show waiting for confirmation state ── */
function showWaitingConfirmation(data){
  if(cardTimer) clearTimeout(cardTimer)
  TAP_CARD.classList.remove('success','printing')
  TAP_ICON.className='ti ti-clock-hour-3'
  TAP_TITLE.textContent='Waiting for Confirmation'
  TAP_SUB.textContent='Please wait for gate authorization'
  CARD_NAME.textContent = data.ownerName || 'Registered User'
  CARD_PLATE.textContent = data.plateNo  || '—'
  CARD_NO.textContent   = 'Card: ' + (data.cardNo || '—')
  CARD_INFO.classList.add('show')
  cardTimer = setTimeout(resetTapCard, 10000)
}

/* ── Show green card success in sidebar ── */
function showCardSuccess(data){
  if(cardTimer) clearTimeout(cardTimer)
  TAP_CARD.classList.add('success')
  TAP_CARD.classList.remove('printing')
  TAP_ICON.className='ti ti-check'
  TAP_TITLE.textContent='Card Accepted!'
  TAP_SUB.textContent=''
  CARD_NAME.textContent = data.ownerName || 'Registered User'
  CARD_PLATE.textContent = data.plateNo  || '—'
  CARD_NO.textContent   = 'Card: ' + (data.cardNo || '—')
  CARD_INFO.classList.add('show')
  cardTimer = setTimeout(resetTapCard, 7000)
}

/* ── Show print state in sidebar ── */
function showPrintState(){
  if(cardTimer) clearTimeout(cardTimer)
  TAP_CARD.classList.add('printing')
  TAP_CARD.classList.remove('success')
  TAP_ICON.className='ti ti-printer'
  TAP_TITLE.textContent='Printing Ticket...'
  TAP_SUB.textContent='Please wait'
  CARD_INFO.classList.remove('show')
}

/* ── Car drive-in and drive-through animations ── */
function startDriveThroughSequence() {
  if (carTimer) clearTimeout(carTimer);
  if (driveTimer) clearTimeout(driveTimer);
  if (finishTimer) clearTimeout(finishTimer);
  
  // Phase 1: Reset to initial off-screen right position instantly
  CAR_GROUP.style.transition = 'none';
  CAR_GROUP.style.transform = 'translateX(450px)';
  CAR_GROUP.style.opacity = '0';
  HEADLIGHT_BM.style.opacity = '0';

  // Force reflow
  CAR_GROUP.getBoundingClientRect();

  // Phase 2: Approach the gate (moves from 450px to 100px)
  carTimer = setTimeout(() => {
    CAR_GROUP.style.transition = 'transform 1.4s cubic-bezier(0.25, 0.46, 0.45, 0.94), opacity 0.5s ease';
    CAR_GROUP.style.transform = 'translateX(50px)';
    CAR_GROUP.style.opacity = '1';
    HEADLIGHT_BM.style.opacity = '0.85';
    
    // When the approach finishes (1.4s later)
    driveTimer = setTimeout(() => {
      // Phase 3: Wait 400ms, then accelerate through the gate and off-screen left
      finishTimer = setTimeout(() => {
        CAR_GROUP.style.transition = 'transform 1.8s cubic-bezier(0.4, 0, 0.2, 1)';
        CAR_GROUP.style.transform = 'translateX(-850px)';
        CAR_GROUP.style.opacity = '1';
        HEADLIGHT_BM.style.opacity = '0';
      }, 400);
    }, 1400);
  }, 50);
}

function resetDriveThroughSequence() {
  if (carTimer) clearTimeout(carTimer);
  if (driveTimer) clearTimeout(driveTimer);
  if (finishTimer) clearTimeout(finishTimer);

  CAR_GROUP.style.transition = 'none';
  CAR_GROUP.style.transform = 'translateX(450px)';
  CAR_GROUP.style.opacity = '0';
  HEADLIGHT_BM.style.opacity = '0';
}

/* ── Barrier with warning lights ── */
function setBarrier(open){
  ARM.style.transform = open ? 'rotate(-85deg)' : 'rotate(0deg)'
  FLOOR_TXT.textContent = open ? 'BARRIER OPEN — PROCEED' : 'BARRIER SECURED'
  
  if (BOX_LED) {
    BOX_LED.setAttribute('fill', open ? '#10b981' : '#ef4444')
  }
  
  if (BOX_ST) {
    BOX_ST.textContent = open ? 'OPEN' : 'CLOSED'
    BOX_ST.setAttribute('fill', open ? '#34d399' : '#f87171')
  }

  // Warning light and beacon (no animation)
  if(open) {
    if (warnLight) {
      warnLight.setAttribute('fill', '#f59e0b');
      warnLight.setAttribute('opacity', '1');
    }
    if (beacon) {
      beacon.setAttribute('opacity', '1');
    }
  } else {
    if (warnLight) {
      warnLight.setAttribute('opacity', '0.3');
    }
    if (beacon) {
      beacon.setAttribute('opacity', '0.4');
    }
  }

  // Toggle active LEDs on cabinet and barrier arm
  if (open) {
    CABINET_LED.setAttribute('fill', '#10b981');
    CABINET_LED.classList.remove('led-red-pulse');
    CABINET_LED.classList.add('led-green-pulse');
    ARM_LED.setAttribute('stroke', '#10b981');
    ARM_LED.classList.remove('led-red-pulse');
    ARM_LED.classList.add('led-green-pulse');
  } else {
    CABINET_LED.setAttribute('fill', '#ef4444');
    CABINET_LED.classList.remove('led-green-pulse');
    CABINET_LED.classList.add('led-red-pulse');
    ARM_LED.setAttribute('stroke', '#ef4444');
    ARM_LED.classList.remove('led-green-pulse');
    ARM_LED.classList.add('led-red-pulse');
  }
  
  if(open){
    startDriveThroughSequence();
  } else {
    resetDriveThroughSequence();
  }
}

/* ── Event handlers ── */

function handleCardTap(data){
  if(resetTimer) clearTimeout(resetTimer)
  document.getElementById('ft-device').textContent='DEVICE: '+(data.serialNo||'SPAZE-01').toUpperCase()
  
  const at = (data.actionType||'').toLowerCase()
  if(at.includes('gateopen')){
    // GateOpen is present → show success and open barrier
    showCardSuccess(data)
    setBarrier(true)
    resetTimer = setTimeout(()=>setBarrier(false), 6000)
  } else {
    // No GateOpen → show waiting confirmation, do NOT open barrier
    showWaitingConfirmation(data)
    setBarrier(false)
  }
}

function handlePrintOnly(data){
  if(resetTimer) clearTimeout(resetTimer)
  document.getElementById('ft-device').textContent='DEVICE: '+(data.serialNo||'SPAZE-01').toUpperCase()
  showPrintState()

  PRINT_TITLE.textContent='Printing ticket...'
  PRINT_SUB.textContent='Please wait'
  PRINT_LED.style.background='#fbbf24'
  PRINT_LED.style.boxShadow='0 0 10px #fbbf24'
  PRINT_LED.style.animation='blink 1s infinite'
  PRINT_ICON.style.color='#fbbf24'
  PRINT_OVERLAY.style.display='flex'

  setTimeout(()=>{
    PRINT_TITLE.textContent='Ticket printed ✓'
    PRINT_SUB.textContent='Please take your ticket'
    PRINT_LED.style.background='#10b981'
    PRINT_LED.style.boxShadow='0 0 10px #10b981'
    PRINT_LED.style.animation='none'
    PRINT_ICON.style.color='#34d399'
  },1400)

  setTimeout(()=>{
    PRINT_OVERLAY.style.display='none'
    resetTapCard()
  },3000)
}

function handlePrintGateOpen(data){
  if(resetTimer) clearTimeout(resetTimer)
  document.getElementById('ft-device').textContent = 'DEVICE: ' + (data.serialNo || 'SPAZE-01').toUpperCase()
  
  showCardSuccess(data)
  setBarrier(true)
  resetTimer = setTimeout(() => {
    setBarrier(false)
    resetTapCard()
  }, 6000)
}

// Socket.IO Client Logic
const socket = io();

socket.on('connect', () => {
  // Local Flask connection is online
});

socket.on('disconnect', () => {
  NET_PILL.className='status-pill offline'; 
  NET_TXT.textContent='DISCONNECTED';
});

// Update backend ASP.NET connection status
socket.on('backend_status', (data) => {
  if (data.status === 'online') {
    NET_PILL.className='status-pill online'; 
    NET_TXT.textContent='ONLINE';
  } else {
    NET_PILL.className='status-pill offline'; 
    NET_TXT.textContent='OFFLINE';
  }
});

// Main event dispatcher from Flask SocketIO
socket.on('kiosk_event', (d) => {
  const at = (d.actionType||d.ActionType||'').toLowerCase()
  const type = (d.type||'').toLowerCase()

  if(type === 'cardtap'){
    handleCardTap(d);
    return;
  }

  if(type === 'printticket'){
    if(at.includes('gateopen') || at.includes('print+gate')){
      handlePrintGateOpen(d);
    } else {
      handlePrintOnly(d);
    }
    return;
  }
});

// Periodic ping to check backend status fallback
function checkNet(){
  fetch('/ping').then(r=>r.json()).then(data => {
    if (data.backend_online) {
       NET_PILL.className='status-pill online'; NET_TXT.textContent='ONLINE'
    } else {
       NET_PILL.className='status-pill offline'; NET_TXT.textContent='OFFLINE'
    }
  }).catch(()=>{
    NET_PILL.className='status-pill offline'; NET_TXT.textContent='DISCONNECTED'
  })
}
setInterval(checkNet, 10000)

</script>
</body>
</html>"""

@app.route('/')
def index():
    return render_template_string(KIOSK_HTML)

@app.route('/config')
def config():
    return jsonify(ticket_config_cache)

@app.route('/ping')
def ping():
    return jsonify({'ok': True, 'backend_online': backend_online})

@app.route('/api/ParkingAction', methods=['POST'])
def parking_action():
    data = request.get_json(force=True, silent=True) or {}
    action_type = data.get('ActionType', data.get('actionType', 'CardTap'))
    at_lower = action_type.lower()

    if 'print' in at_lower and 'gate' in at_lower:
        event_type = 'printTicket'
    elif 'print' in at_lower:
        event_type = 'printTicket'
    else:
        event_type = 'cardTap'

    payload = {
        'type':       event_type,
        'serialNo':   data.get('SerialNo',   data.get('serialNo',   '')),
        'actionType': action_type,
        'cardNo':     data.get('CardNo',     data.get('cardNo',     '')),
        'ownerName':  data.get('OwnerName',  data.get('ownerName',  '')),
        'plateNo':    data.get('PlateNo',    data.get('plateNo',    '')),
        'cardType':   data.get('CardType',   data.get('cardType',   '')),
        'reader':     data.get('Reader',     data.get('reader',     0)),
    }
    socketio.emit('kiosk_event', payload)
    return jsonify({'logged': True})

if __name__ == '__main__':
    # Try to set resource limits if possible (Linux only)
    try:
        import resource
        # Limit memory usage to ~400MB to leave room for system
        try:
            # Set soft and hard limits for data segment
            resource.setrlimit(resource.RLIMIT_DATA, (400 * 1024 * 1024, 500 * 1024 * 1024))
        except Exception:
            pass
        # Limit number of file descriptors
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (256, 512))
        except Exception:
            pass
    except ImportError:
        pass
    threading.Thread(target=sse_relay, daemon=True).start()
    threading.Thread(target=fetch_ticket_config, daemon=True).start()
    threading.Thread(target=poll_parking_actions, daemon=True).start()
    # Run with debug=False (critical for production/low memory)
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, use_reloader=False)