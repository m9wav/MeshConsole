"""
MeshConsole CLI
----------------
Command-line interface with argparse setup and dispatch logic.

Extracted from the main() function in core.py.

Author: M9WAV
License: MIT
"""

import argparse
import json
import logging
import os
import sys

logger = logging.getLogger(__name__)


def _version() -> str:
    try:
        from meshconsole import __version__
        return __version__
    except Exception:
        return 'unknown'


def build_parser() -> argparse.ArgumentParser:
    """Build and return the argparse parser with all subcommands."""
    parser = argparse.ArgumentParser(
        description="MeshConsole - Send and receive messages over Meshtastic and MeshCore devices.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )

    parser.add_argument('--version', action='version', version=f'MeshConsole {_version()}')
    parser.add_argument('--config', metavar='PATH', default=None,
                        help="Path to config.ini (default: $MESHCONSOLE_CONFIG, else ./config.ini). "
                             "Relative database/log paths are then resolved next to that file.")

    subparsers = parser.add_subparsers(dest='command', help='Available commands')

    # ── Common arguments factory ──────────────────────────────

    def add_connection_args(sub):
        """Add shared connection arguments to a subparser."""
        sub.add_argument('--ip', type=str, required=False,
                         help="IP address of the Meshtastic device (uses config.ini if not specified)")
        sub.add_argument('--usb', action='store_true',
                         help="Connect via USB instead of TCP")
        sub.add_argument('--port', type=str, required=False,
                         help="Serial port for USB connection (e.g., /dev/cu.usbserial-0001)")
        # New v3.0 backend arguments
        sub.add_argument('--backend', choices=['meshtastic', 'meshcore', 'dual', 'auto'],
                         default=None,
                         help="Backend mode (default: from config)")
        sub.add_argument('--mc-ble', type=str, metavar='ADDRESS',
                         help="MeshCore BLE device address")
        sub.add_argument('--mc-serial', type=str, metavar='PORT',
                         help="MeshCore serial port")
        sub.add_argument('--mc-tcp', type=str, metavar='HOST:PORT',
                         help="MeshCore TCP host:port")
        sub.add_argument('--device', action='append', metavar='TYPE:CONN:ADDR',
                         dest='devices', default=None,
                         help="Add a device (repeatable). Format: meshtastic:usb:/dev/ttyACM0 or meshcore:tcp:host:port")

    # ── send ──────────────────────────────────────────────────

    send_parser = subparsers.add_parser('send', help='Send a message to a node')
    add_connection_args(send_parser)
    send_parser.add_argument('--dest', type=str, required=True,
                             help="Destination node ID to send the message to")
    send_parser.add_argument('--message', type=str, required=True,
                             help="Message to send")
    send_parser.add_argument('--verbose', action='store_true',
                             help="Enable verbose output")

    # ── listen ────────────────────────────────────────────────

    listen_parser = subparsers.add_parser('listen', help='Listen for incoming messages')
    add_connection_args(listen_parser)
    listen_parser.add_argument('--sender', type=str, required=False,
                               help="Sender ID to filter messages")
    listen_parser.add_argument('--web', action='store_true',
                               help="Enable the web server")
    listen_parser.add_argument('--verbose', action='store_true',
                               help="Enable verbose output")

    # ── serve ─────────────────────────────────────────────────

    serve_parser = subparsers.add_parser(
        'serve', help='Run the dashboard: listen on all radios and serve the web UI '
                      '(same as "listen --web")')
    add_connection_args(serve_parser)
    serve_parser.add_argument('--sender', type=str, required=False,
                              help="Sender ID to filter messages")
    serve_parser.add_argument('--verbose', action='store_true',
                              help="Enable verbose output")

    # ── nodes ─────────────────────────────────────────────────

    nodes_parser = subparsers.add_parser('nodes', help='List all known nodes')
    add_connection_args(nodes_parser)

    # ── export ────────────────────────────────────────────────

    export_parser = subparsers.add_parser('export', help='Export data to a file')
    export_parser.add_argument('--format', choices=['json', 'csv'], default='json',
                               help='Export format')

    # ── stats ─────────────────────────────────────────────────

    subparsers.add_parser('stats', help='Display network statistics')

    # ── traceroute ────────────────────────────────────────────

    traceroute_parser = subparsers.add_parser('traceroute', help='Perform a traceroute to a node')
    add_connection_args(traceroute_parser)
    traceroute_parser.add_argument('--dest', type=str, required=True,
                                   help="Destination node ID for traceroute")
    traceroute_parser.add_argument('--hop-limit', type=int, default=10,
                                   help="Maximum hop limit for traceroute")
    traceroute_parser.add_argument('--verbose', action='store_true',
                                   help="Enable verbose output")

    # ── db ────────────────────────────────────────────────────

    hash_parser = subparsers.add_parser(
        'hash-password',
        help='Create an auth_password_hash value for config.ini')
    hash_parser.add_argument('--password', type=str, default=None,
                             help="Password to hash (prompted for when omitted)")

    subparsers.add_parser(
        'reset-password',
        help='Forget the operator password that was chosen in the browser')

    feeder_parser = subparsers.add_parser(
        'feeder',
        help='Post what a MeshCore radio on this computer hears to a MeshConsole '
             'station elsewhere (listen only: nothing is sent through the radio)')
    feeder_parser.add_argument('--url', type=str, required=True, metavar='ADDRESS',
                               help="The station's address, e.g. https://mesh.example")
    feeder_parser.add_argument('--key-file', type=str, default=None, metavar='PATH',
                               help="File holding this feeder's key "
                                    "(default: the MESHCONSOLE_FEEDER_KEY environment variable)")
    feeder_parser.add_argument('--usb', type=str, default=None, metavar='PORT',
                               help="Serial port of a MeshCore companion radio")
    feeder_parser.add_argument('--tcp', type=str, default=None, metavar='HOST:PORT',
                               help="A MeshCore companion radio reached over TCP")
    feeder_parser.add_argument('--ble', type=str, default=None, metavar='ADDRESS',
                               help="A MeshCore companion radio reached over Bluetooth")
    feeder_parser.add_argument('--ble-pin', type=str, default=None, metavar='PIN',
                               help="Pairing PIN for --ble, when the radio asks for one")
    feeder_parser.add_argument('--stdin', action='store_true',
                               help="Read frames as lines of JSON on standard input "
                                    '({"hex": ..., "snr": ..., "rssi": ...}) instead of from a radio')
    feeder_parser.add_argument('--allow-http', action='store_true',
                               help="Post over plain http (the key is then sent in the clear)")

    subparsers.add_parser(
        'feeder-key',
        help="Make a key for a feeder, to put under [Feeder.<name>] in the station's config.ini")

    db_parser = subparsers.add_parser('db', help='Database maintenance')
    db_sub = db_parser.add_subparsers(dest='db_command', help='Maintenance action')
    db_sub.add_parser('info', help='Show database size, row counts and date range')
    prune_parser = db_sub.add_parser('prune', help='Delete packets older than N days')
    prune_parser.add_argument('--days', type=int, default=None,
                              help="Age limit in days (default: [Database] max_age_days)")
    prune_parser.add_argument('--messages-days', type=int, default=None,
                              help="Age limit for stored messages "
                                   "(default: [Database] messages_max_age_days; 0 keeps them)")
    db_sub.add_parser('compact', help='Reclaim disk space (VACUUM); can take a while')

    return parser


def _parse_device_spec(spec):
    """Parse a --device TYPE:CONN:ADDR spec into a config dict.

    Accepted formats:
        meshtastic:usb:/dev/ttyACM0
        meshtastic:tcp:192.168.1.100
        meshcore:usb:/dev/ttyUSB0
        meshcore:ble:AA:BB:CC:DD:EE:FF
        meshcore:tcp:host:port
    """
    parts = spec.split(':', 2)
    if len(parts) < 3 or not parts[2].strip():
        raise ValueError(f"Invalid --device format: {spec}. Expected TYPE:CONN:ADDR")

    btype, conn, addr = parts[0].strip().lower(), parts[1].strip().lower(), parts[2].strip()
    cfg = {
        'type': btype,
        'connection_type': conn,
        'ip': '',
        'serial_port': '',
        'ble_address': '',
        'ble_pin': '',
        'tcp_host': '',
        'tcp_port': '',
        'device_id': '',
    }

    if btype == 'meshtastic':
        if conn == 'usb':
            cfg['serial_port'] = addr
        elif conn == 'tcp':
            cfg['ip'] = addr
    elif btype == 'meshcore':
        if conn == 'usb':
            cfg['serial_port'] = addr
        elif conn == 'ble':
            cfg['ble_address'] = addr
        elif conn == 'tcp':
            if ':' in addr:
                host, port = addr.rsplit(':', 1)
                cfg['tcp_host'] = host
                cfg['tcp_port'] = port
            else:
                cfg['tcp_host'] = addr

    from meshconsole.devices import DeviceConfigError, validate_device_config
    try:
        validate_device_config(cfg)
    except DeviceConfigError as e:
        raise ValueError(f"Invalid --device {spec!r}: {e}") from None
    return cfg


def _apply_backend_env(args):
    """Translate --backend / --mc-* / --device CLI args into environment variables.

    MeshtasticTool.__init__ and _connect_meshcore() already read these env
    vars, so setting them before instantiation is the simplest bridge.

    When --usb is passed without --port and --mc-serial, and no explicit
    backend is set, defaults to 'auto' mode for USB auto-detection.

    If no backend is specified and meshtastic is unavailable but meshcore is,
    defaults to meshcore mode.

    v3.2.0: --device repeatable args are stored in MESHCONSOLE_DEVICES env var
    as JSON for the orchestrator to read.
    """
    # Handle --device repeatable args (v3.2.0 multi-device)
    devices = getattr(args, 'devices', None)
    if devices:
        configs = [_parse_device_spec(d) for d in devices]
        os.environ['MESHCONSOLE_DEVICE_CONFIGS'] = json.dumps(configs)
        # Infer backend mode from device types
        types = {c['type'] for c in configs}
        if 'meshtastic' in types and 'meshcore' in types:
            os.environ['MESHCONSOLE_BACKEND_MODE'] = 'dual'
        elif 'meshcore' in types:
            os.environ['MESHCONSOLE_BACKEND_MODE'] = 'meshcore'
        else:
            os.environ['MESHCONSOLE_BACKEND_MODE'] = 'meshtastic'
        return  # --device overrides all other backend args

    backend = getattr(args, 'backend', None)

    # Auto-detect mode: --usb without explicit ports and no explicit backend
    if not backend:
        usb = getattr(args, 'usb', False)
        port = getattr(args, 'port', None)
        mc_serial = getattr(args, 'mc_serial', None)
        if usb and not port and not mc_serial:
            backend = 'auto'

    # If no backend specified, check availability and fall back.  Only where
    # the configuration leaves the mode at its default: one that names a mode
    # (feeders, auto, ...) means it, whichever radio libraries are installed.
    if not backend and _configured_mode() == 'meshtastic':
        try:
            from meshconsole.backend.meshtastic import MESHTASTIC_AVAILABLE
        except ImportError:
            MESHTASTIC_AVAILABLE = False
        if not MESHTASTIC_AVAILABLE:
            try:
                from meshconsole.backend.meshcore import MESHCORE_AVAILABLE
            except ImportError:
                MESHCORE_AVAILABLE = False
            if MESHCORE_AVAILABLE:
                logger.info("Meshtastic unavailable; defaulting to meshcore backend.")
                backend = 'meshcore'

    if backend:
        os.environ['MESHCONSOLE_BACKEND_MODE'] = backend

    mc_ble = getattr(args, 'mc_ble', None)
    if mc_ble:
        os.environ['MESHCORE_CONNECTION_TYPE'] = 'ble'
        os.environ['MESHCORE_BLE_ADDRESS'] = mc_ble

    mc_serial = getattr(args, 'mc_serial', None)
    if mc_serial:
        os.environ['MESHCORE_CONNECTION_TYPE'] = 'usb'
        os.environ['MESHCORE_SERIAL_PORT'] = mc_serial

    mc_tcp = getattr(args, 'mc_tcp', None)
    if mc_tcp:
        os.environ['MESHCORE_CONNECTION_TYPE'] = 'tcp'
        if ':' in mc_tcp:
            host, port = mc_tcp.rsplit(':', 1)
            os.environ['MESHCORE_TCP_HOST'] = host
            os.environ['MESHCORE_TCP_PORT'] = port
        else:
            os.environ['MESHCORE_TCP_HOST'] = mc_tcp


def _make_tool(args, **extra):
    from meshconsole.core import MeshtasticTool
    return MeshtasticTool(
        device_ip=getattr(args, 'ip', None),
        serial_port=getattr(args, 'port', None),
        connection_type='usb' if getattr(args, 'usb', False) else None,
        verbose=getattr(args, 'verbose', False),
        **extra,
    )


def _fmt_bytes(n) -> str:
    n = float(n or 0)
    for unit in ('B', 'KB', 'MB', 'GB'):
        if n < 1024 or unit == 'GB':
            return f"{n:.0f} {unit}" if unit == 'B' else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


def _db_command(args) -> int:
    """``meshconsole db info|prune|compact`` — works without any radio."""
    from meshconsole.config import MeshConsoleConfig
    from meshconsole.database import DatabaseHandler

    settings = MeshConsoleConfig()
    action = getattr(args, 'db_command', None)
    if not action:
        print("usage: meshconsole db {info,prune,compact}")
        return 2

    db = DatabaseHandler(settings.database_file)
    try:
        if action == 'info':
            if hasattr(db, 'db_info'):
                info = db.db_info()
            else:
                info = {'path': os.path.abspath(settings.database_file)}
                try:
                    info['size_bytes'] = os.path.getsize(settings.database_file)
                except OSError:
                    pass
                with db.lock:
                    db.cursor.execute("SELECT COUNT(*), MIN(timestamp), MAX(timestamp) FROM packets")
                    count, oldest, newest = db.cursor.fetchone()
                info.update(packets=count, oldest=oldest, newest=newest)
            print("Database")
            for key, value in info.items():
                if key.endswith('_bytes'):
                    value = _fmt_bytes(value)
                    key = key[:-6]
                print(f"  {key.replace('_', ' '):<18} {value}")
            print(f"  {'retention':<18} packets {settings.db_max_age_days or 'unlimited'} days, "
                  f"messages {settings.db_messages_max_age_days or 'unlimited'} days, "
                  f"size cap {settings.db_max_size_mb or 'none'} MB")

        elif action == 'prune':
            days = (args.days if args.days is not None else settings.db_max_age_days) or 0
            msg_days = (args.messages_days if args.messages_days is not None
                        else settings.db_messages_max_age_days) or 0
            if days <= 0 and msg_days <= 0:
                print("Nothing to do: give --days N or --messages-days N "
                      "(or set [Database] max_age_days / messages_max_age_days).")
                return 2
            # prune_old_packets never touches messages; prune them explicitly, so
            # `--messages-days N` actually deletes chat history as it says it does.
            result = db.prune_old_packets(days)
            result['messages_deleted'] = db.prune_messages(msg_days, pause_s=0)
            print(f"Pruned: {result.get('packets_deleted', 0)} packets older than {days} days, "
                  f"{result['messages_deleted']} messages older than {msg_days} days.")

        elif action == 'compact':
            before = os.path.getsize(settings.database_file) if os.path.exists(settings.database_file) else 0
            if hasattr(db, 'compact'):
                db.compact()
            else:
                with db.lock:
                    db.conn.commit()
                    db.conn.execute("VACUUM")
            after = os.path.getsize(settings.database_file) if os.path.exists(settings.database_file) else 0
            print(f"Compacted: {_fmt_bytes(before)} -> {_fmt_bytes(after)}")
        return 0
    finally:
        db.close()


def _hash_password_command(args) -> int:
    """Print a salted scrypt hash for ``[Security] auth_password_hash``."""
    from meshconsole.web import hash_password

    password = args.password
    if password is None:
        import getpass
        password = getpass.getpass('Password: ')
        if password != getpass.getpass('Again: '):
            print("Passwords do not match.", file=sys.stderr)
            return 1
    if len(password) < 8:
        print("Use at least 8 characters.", file=sys.stderr)
        return 1
    print("Put this in config.ini under [Security] (and remove auth_password):\n")
    print(f"auth_password_hash = {hash_password(password)}")
    return 0


def _reset_password_command(args) -> int:
    """Remove the operator password chosen in the browser (first-run setup).

    A password in config.ini is not touched.  Restart MeshConsole afterwards.
    """
    from meshconsole.config import MeshConsoleConfig
    from meshconsole.web import stored_password_path

    settings = MeshConsoleConfig()
    path = stored_password_path(settings.database_file)
    if not path:
        print("This database has no place for a stored password.", file=sys.stderr)
        return 1
    try:
        os.remove(path)
    except FileNotFoundError:
        print(f"No stored operator password ({path} does not exist).")
        from meshconsole.web import DEFAULT_PASSWORDS
        plain = (settings.get('Security', 'auth_password', fallback='') or '').strip()
        if (plain and plain.lower() not in DEFAULT_PASSWORDS) or \
                (settings.get('Security', 'auth_password_hash', fallback='') or '').strip():
            print("The password in use comes from [Security] in config.ini; change it there.")
        return 0
    except OSError as e:
        print(f"Could not remove {path}: {e}", file=sys.stderr)
        return 1
    print(f"Removed {path}.")
    print("Restart MeshConsole. With [Security] first_run_setup = true the next visitor from the "
          "local network chooses a new operator password.")
    return 0


def _configured_mode() -> str:
    """The backend mode the environment or the config file asks for
    (``meshtastic`` when neither says)."""
    try:
        from meshconsole.config import MeshConsoleConfig
        return MeshConsoleConfig().backend_mode
    except Exception:
        return 'meshtastic'


def _feeder_command(args) -> int:
    """Run the feeder until interrupted.  Needs no config.ini and opens no
    database: it is meant for a computer that is not a station."""
    from meshconsole import feeder_client
    chosen = [bool(args.usb), bool(args.tcp), bool(args.ble), bool(args.stdin)]
    if sum(chosen) != 1:
        print("Give exactly one of --usb, --tcp, --ble or --stdin.", file=sys.stderr)
        return 2
    try:
        return feeder_client.run(
            args.url, key_file=args.key_file, usb=args.usb, tcp=args.tcp, ble=args.ble,
            ble_pin=args.ble_pin, stdin=args.stdin, allow_http=args.allow_http)
    except feeder_client.FeederError as e:
        print(f"meshconsole feeder: {e}", file=sys.stderr)
        return 2


def _feeder_key_command(args) -> int:
    import secrets
    print(secrets.token_urlsafe(32))
    return 0


def dispatch(args):
    """Execute the CLI command described by *args*.

    This is separated from main() so it can be called from tests or
    alternative entry points without re-parsing sys.argv.
    """
    # --config must be in the environment before anything reads the config.
    config_path = getattr(args, 'config', None)
    if config_path:
        from meshconsole.config import ENV_CONFIG_FILE
        if not os.path.isfile(config_path):
            print(f"Config file not found: {config_path}", file=sys.stderr)
            sys.exit(2)
        os.environ[ENV_CONFIG_FILE] = os.path.abspath(config_path)

    # The feeder commands run on a computer that is not a station: they say
    # what they are doing on the console and leave no log file behind.
    if args.command == 'feeder-key':
        sys.exit(_feeder_key_command(args))
    if args.command == 'feeder':
        import logging
        from meshconsole.logging_setup import LOG_FORMAT
        logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, force=True)
        sys.exit(_feeder_command(args))

    # Lazy import to avoid circular imports and keep startup fast
    from meshconsole.core import MeshtasticToolError, configure_logging

    configure_logging()

    command = args.command
    if command is None:
        build_parser().print_help()
        return

    if command == 'db':
        sys.exit(_db_command(args))

    if command == 'hash-password':
        sys.exit(_hash_password_command(args))

    if command == 'reset-password':
        sys.exit(_reset_password_command(args))

    # Bridge CLI --backend/--mc-* args into env vars for the orchestrator
    try:
        _apply_backend_env(args)
    except ValueError as e:
        print(str(e), file=sys.stderr)
        sys.exit(2)

    tool = None
    try:
        if command == 'send':
            tool = _make_tool(args)
            tool._connect_interface(require_connection=True)
            tool.send_message(destination_id=args.dest, message=args.message)
            print(f"Message sent to {args.dest}.")

        elif command in ('listen', 'serve'):
            tool = _make_tool(
                args,
                sender_filter=getattr(args, 'sender', None),
                web_enabled=(command == 'serve') or getattr(args, 'web', False),
            )
            # Connects the radios itself (after the web server is up).
            tool.start_listening()

        elif command == 'nodes':
            tool = _make_tool(args)
            tool._connect_interface(require_connection=True)
            tool.list_nodes()

        elif command == 'export':
            tool = _make_tool(args)
            tool.export_data(export_format=args.format)

        elif command == 'stats':
            tool = _make_tool(args)
            tool.display_stats()

        elif command == 'traceroute':
            tool = _make_tool(args)
            tool.is_traceroute_mode = True
            tool._connect_interface(require_connection=True)
            result = tool.run_traceroute(args.dest, hop_limit=args.hop_limit)
            if result.get('timeout'):
                print("Traceroute timed out.")
            elif not result.get('success', True):
                print(f"Traceroute failed: {result.get('error', 'unknown error')}")
            elif result.get('backend') == 'meshcore':
                hops = [str(h.get('node', h)) if isinstance(h, dict) else str(h)
                        for h in (result.get('route') or [])]
                print(f"Route to {args.dest}: {' -> '.join(hops) or '(direct)'}")

        else:
            build_parser().print_help()

    except MeshtasticToolError as e:
        logger.error(f"An error occurred: {e}")
        sys.exit(1)
    except (ConnectionError, TimeoutError, OSError) as e:
        logger.error(f"Device error: {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        logger.info("Program interrupted by user.")
        sys.exit(0)
    finally:
        if tool is not None:
            tool.cleanup()


def cli_main(argv=None):
    """Entry point: parse args and dispatch."""
    parser = build_parser()
    args = parser.parse_args(argv)
    dispatch(args)
