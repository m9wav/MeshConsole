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


class RecipientUnknownError(MeshtasticToolError, LookupError):
    """The radio refused a message because it cannot address the recipient.

    A MeshCore radio encrypts a direct message with the recipient's full
    public key, which it only has for nodes in its own contact list.  This
    is an ordinary outcome of messaging a node the radio has not met, not a
    fault.
    """


# Preferred name going forward; the old one stays for existing imports.
MeshConsoleError = MeshtasticToolError
