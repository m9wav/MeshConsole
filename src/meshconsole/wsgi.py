"""
WSGI entry point for running MeshConsole under gunicorn (or any WSGI server).

    gunicorn --workers 1 --threads 32 --bind 127.0.0.1:5055 meshconsole.wsgi:application

Use exactly ONE worker: the process owns the radio connections.  Configuration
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
tool.start_background()
atexit.register(tool.cleanup)

application = create_app(tool)
app = application
