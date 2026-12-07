"""
MeshConsole Errors
------------------
Exception types shared across the package.

Author: M9WAV
License: MIT
"""


class MeshtasticToolError(Exception):
    """Raised for unrecoverable MeshConsole errors (bad config, no device...)."""


class TracerouteBusyError(MeshtasticToolError):
    """A traceroute is already in flight; only one may run at a time."""


class UnknownDeviceError(MeshtasticToolError, LookupError):
    """A ``device_id`` was given that matches none of the configured radios."""


# Preferred name going forward; the old one stays for existing imports.
MeshConsoleError = MeshtasticToolError
