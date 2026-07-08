"""
Gunicorn config for SPAZE Kiosk — ARM armv7l device
Run with: gunicorn -c gunicorn_config.py kiosk_server:app

Install deps once on the ARM device:
    pip3 install gunicorn gevent
"""
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# --- Worker ---
worker_class       = "gevent"      # Cooperative I/O — handles many SSE connections on 1 CPU
workers            = 1             # MUST be 1: shared 'clients' list in kiosk_server.py
worker_connections = 10            # Max concurrent greenlets (1 browser + a few API calls)
timeout            = 3600          # 1-hour timeout — SSE connections are long-lived
graceful_timeout   = 10

# --- Binding ---
bind = "0.0.0.0:5000"

# --- Logging (reduce log noise on low-resource device) ---
accesslog = "-"
errorlog  = "-"
loglevel  = "warning"

# --- Startup hook ---
def post_fork(server, worker):
    """Called after each worker is forked — starts background threads inside the worker.
    This is the correct place because gevent monkey-patching is already active here.
    """
    import sys
    try:
        app = worker.wsgi
        if app and hasattr(app, "__module__"):
            module_name = app.__module__
            module = sys.modules.get(module_name)
            if module and hasattr(module, "_startup"):
                print(f"[gunicorn] Calling _startup() for loaded module: {module_name}")
                module._startup()
                return
    except Exception as e:
        print(f"[gunicorn] Dynamic post_fork startup failed: {e}")

    try:
        import kiosk_server
        kiosk_server._startup()
    except Exception as e:
        print(f"[gunicorn] Fallback direct kiosk_server startup failed: {e}")
