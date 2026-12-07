"""Thin shim so `gunicorn wsgi:application` keeps working from a checkout or an
existing deployment directory.  The real entry point is `meshconsole.wsgi`."""

import os

# Resolve config.ini / database / logs relative to this file, as before.
os.chdir(os.path.dirname(os.path.abspath(__file__)))

from meshconsole.wsgi import application, app  # noqa: E402,F401
