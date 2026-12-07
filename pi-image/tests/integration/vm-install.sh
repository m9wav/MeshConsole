#!/bin/bash
# Runs inside the test VM as root: installs the daemon the way customize.sh
# installs it in the image, with shorter timers so a test run takes minutes.
set -euo pipefail
src="${1:-/tmp/in}"
install -o root -g root -m 0755 "$src/meshconsole-netsetup"         /usr/local/sbin/meshconsole-netsetup
install -o root -g root -m 0644 "$src/meshconsole-netsetup.service" /etc/systemd/system/meshconsole-netsetup.service
install -o root -g root -m 0644 "$src/meshconsole-captive.conf"     /etc/NetworkManager/dnsmasq-shared.d/meshconsole-captive.conf
mkdir -p /etc/systemd/system/meshconsole-netsetup.service.d /etc/meshconsole
cat > /etc/systemd/system/meshconsole-netsetup.service.d/test-timers.conf <<CONF
[Service]
Environment=MESHCONSOLE_NETSETUP_GRACE=${GRACE:-15}
Environment=MESHCONSOLE_NETSETUP_LOSS=${LOSS:-20}
Environment=MESHCONSOLE_NETSETUP_RETRY=${RETRY:-40}
Environment=MESHCONSOLE_NETSETUP_RETRY_WINDOW=${RETRY_WINDOW:-30}
Environment=MESHCONSOLE_NETSETUP_PORTAL_IDLE=${PORTAL_IDLE:-20}
Environment=MESHCONSOLE_NETSETUP_POLL=2
CONF
# Something answering on port 80, standing in for the MeshConsole dashboard
cat > /usr/local/sbin/fake-dashboard <<'PY'
#!/usr/bin/python3
from http.server import BaseHTTPRequestHandler, HTTPServer


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"MESHCONSOLE DASHBOARD\n"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


HTTPServer(("0.0.0.0", 80), Handler).serve_forever()
PY
chmod 0755 /usr/local/sbin/fake-dashboard
systemctl daemon-reload
