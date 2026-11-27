"""Central configuration, overridable with environment variables."""
import os

HOST = os.environ.get("HOST", "0.0.0.0")
TCP_PORT = int(os.environ.get("TCP_PORT", "9000"))      # ledger (reliable)
UDP_PORT = int(os.environ.get("UDP_PORT", "9001"))      # presence (fast, lossy)
HTTP_PORT = int(os.environ.get("HTTP_PORT", "8080"))    # gateway + web UI

# Where the gateway finds the other two servers (docker-compose overrides these).
LEDGER_HOST = os.environ.get("LEDGER_HOST", "127.0.0.1")
PRESENCE_HOST = os.environ.get("PRESENCE_HOST", "127.0.0.1")

# Demo knob: make the presence server drop this fraction of incoming datagrams
# (0.3 = 30%) to prove the app still works over a lossy UDP link.
UDP_DROP_RATE = float(os.environ.get("UDP_DROP_RATE", "0"))
