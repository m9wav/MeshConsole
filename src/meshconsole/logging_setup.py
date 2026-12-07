"""
MeshConsole Logging Setup
-------------------------
Rotating-file + console logging driven by the ``[Logging]`` config section.

Author: M9WAV
License: MIT
"""

import logging
import os
from logging.handlers import RotatingFileHandler

from meshconsole.config import MeshConsoleConfig

LOG_FORMAT = '%(asctime)s %(levelname)s [%(name)s]: %(message)s'


def configure_logging(config_file=None):
    """Configure logging settings with rotation support.

    ``config_file`` defaults to ``$MESHCONSOLE_CONFIG`` or ``config.ini``.
    The log file path follows the same rule as the database path: absolute
    paths are used as-is, relative paths are relative to the config file's
    directory when a config was named explicitly, and to the working
    directory otherwise.  If the log file cannot be opened (read-only
    directory, missing permissions) logging falls back to console only
    rather than preventing start-up.
    """
    cfg = MeshConsoleConfig(config_file)

    level = getattr(logging, str(cfg.log_level).upper(), logging.INFO)
    formatter = logging.Formatter(LOG_FORMAT)

    handlers = []
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    handlers.append(console_handler)

    file_error = None
    log_file = cfg.log_file
    if log_file:
        try:
            parent = os.path.dirname(os.path.abspath(log_file))
            os.makedirs(parent, exist_ok=True)
            file_handler = RotatingFileHandler(
                log_file,
                maxBytes=max(1, cfg.log_max_size_mb) * 1024 * 1024,
                backupCount=cfg.log_backup_count,
            )
            file_handler.setFormatter(formatter)
            handlers.insert(0, file_handler)
        except OSError as e:
            file_error = e

    root = logging.getLogger()
    # Re-configuring (tests, repeated CLI dispatch) must not stack handlers.
    for h in list(root.handlers):
        root.removeHandler(h)
        try:
            h.close()
        except Exception:
            pass
    logging.basicConfig(level=level, handlers=handlers)

    logging.getLogger('urllib3').setLevel(logging.WARNING)
    logging.getLogger('werkzeug').setLevel(logging.WARNING)
    logging.getLogger('waitress').setLevel(logging.WARNING)

    if file_error is not None:
        logging.getLogger(__name__).warning(
            f"Cannot write log file {log_file}: {file_error}; logging to console only"
        )
