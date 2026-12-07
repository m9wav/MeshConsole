"""
WSGI entry point for running MeshConsole under gunicorn (or any WSGI server).

    gunicorn --workers 1 --threads 32 --bind 127.0.0.1:5055 meshconsole.wsgi:application

Use exactly ONE worker and do not use --preload: the process owns the radio
connections.  Give it plenty of threads (32): each open browser tab holds one
for live updates ([Web] sse_max_clients caps them, 16 by default here).  Configuration
is read from ``config.ini`` in the working directory, or from the file named
by the ``MESHCONSOLE_CONFIG`` environment variable.

Radios are connected in the background, so the web UI comes up immediately
and devices that are missing at boot are retried until they appear.

Author: M9WAV
License: MIT
"""

import atexit

from meshconsole.core import MeshtasticTool, configure_logging
from meshconsole.web import create_app

configure_logging()

tool = MeshtasticTool(web_enabled=True)

# Every open browser tab holds one server thread for its live-update stream.
# Unless the operator chose a cap, keep streams well below the recommended
# `--threads 32` so they can never starve ordinary requests.
if not tool.config.has_option('Web', 'sse_max_clients'):
    tool._sse.max_subscribers = min(tool._sse.max_subscribers, 16)

tool.start_background()
atexit.register(tool.cleanup)

application = create_app(tool)
app = application
