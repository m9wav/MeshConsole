"""
MeshConsole Configuration
-------------------------
Configuration loading, validation, and defaults.

Supports INI files, environment variable overrides, and new MeshCore sections
while maintaining full backward compatibility with existing v2.x configs.

Author: M9WAV
License: MIT
"""

import configparser
import json
import logging
import os

logger = logging.getLogger(__name__)

DEFAULT_CONFIG_FILE = 'config.ini'
ENV_CONFIG_FILE = 'MESHCONSOLE_CONFIG'
# How often a station asks nearby MeshCore repeaters for their regions unless told otherwise.
REGION_ASK_HOURS = 24.0
# A node neither heard nor seen relaying for this many days is left out of the
# site: its lists, its maps and the names given to the hops of a route.
NODE_LIST_DAYS = 30


def resolve_config_path(config_file=None) -> tuple[str, str | None]:
    """Work out which config file to read and where relative paths live.

    Precedence: an explicit ``config_file`` argument, then the
    ``MESHCONSOLE_CONFIG`` environment variable (set by ``--config``), then
    ``config.ini`` in the working directory.

    Returns ``(path, base_dir)``.  ``base_dir`` is the config file's directory
    when the file was named explicitly — relative ``[Database] file`` and
    ``[Logging] file`` values are then resolved against it — and ``None`` for
    the default ``config.ini``, which keeps the historical behaviour of
    resolving relative paths against the working directory.
    """
    explicit = None
    if config_file and config_file != DEFAULT_CONFIG_FILE:
        explicit = config_file
    elif os.getenv(ENV_CONFIG_FILE):
        explicit = os.getenv(ENV_CONFIG_FILE)
    if explicit:
        path = os.path.abspath(os.path.expanduser(explicit))
        return path, os.path.dirname(path)
    return DEFAULT_CONFIG_FILE, None


def resolve_data_path(path: str, base_dir: str | None) -> str:
    """Resolve a data-file path from the config (see resolve_config_path)."""
    if not path:
        return path
    path = os.path.expanduser(path)
    if os.path.isabs(path) or not base_dir:
        return path
    return os.path.join(base_dir, path)


def _split_list(value: str) -> list[str]:
    return [v.strip() for v in (value or '').split(',') if v.strip()]



def node_list_days(value) -> int:
    """``[Web] hide_nodes_after_days`` as a number of days: the default when
    it is not set or not a number, never less than 0."""
    text = str(value if value is not None else '').strip()
    if not text:
        return NODE_LIST_DAYS
    try:
        return max(0, int(text))
    except ValueError:
        logger.warning(f"[Web] hide_nodes_after_days is not a whole number; using {NODE_LIST_DAYS}")
        return NODE_LIST_DAYS

class MeshConsoleConfig:
    """Configuration manager for MeshConsole.

    Loads from INI file with environment variable overrides.
    Missing sections/keys fall back to sensible defaults.
    """

    def __init__(self, config_file=None):
        self.config_file, self.base_dir = resolve_config_path(config_file)
        # interpolation=None: values such as webhook URLs or passwords may
        # legitimately contain '%'.
        self._parser = configparser.ConfigParser(interpolation=None)
        try:
            read = self._parser.read(self.config_file)
        except configparser.Error as e:
            raise ValueError(f"Invalid config file {self.config_file}: {e}") from e
        self.loaded = bool(read)
        if self.base_dir is not None and not self.loaded:
            # An explicitly named config that is missing is an error worth
            # hearing about; the default config.ini is optional.
            logger.warning(f"Config file not found: {self.config_file} (using defaults)")

    @property
    def parser(self) -> configparser.ConfigParser:
        """The underlying ConfigParser (what ``orchestrator.config`` exposes)."""
        return self._parser

    def resolve_path(self, path: str) -> str:
        return resolve_data_path(path, self.base_dir)

    # ── Backend mode ──────────────────────────────────────────────

    @property
    def backend_mode(self) -> str:
        """Return the backend mode: 'meshtastic', 'meshcore', 'dual' or 'auto'.

        ``auto`` means no devices are configured explicitly: USB radios are
        detected at start-up and whenever one is plugged in later.
        """
        return (
            os.getenv('MESHCONSOLE_BACKEND_MODE')
            or self._parser.get('Backend', 'mode', fallback='meshtastic')
        ).strip().lower()

    # ── Meshtastic device settings ────────────────────────────────

    @property
    def connection_type(self) -> str:
        return (
            os.getenv('MESHTASTIC_CONNECTION_TYPE')
            or self._parser.get('Device', 'connection_type', fallback='tcp')
        )

    @property
    def device_ip(self) -> str:
        return (
            os.getenv('MESHTASTIC_DEVICE_IP')
            or self._parser.get('Device', 'ip', fallback='127.0.0.1')
        )

    @property
    def serial_port(self) -> str | None:
        val = (
            os.getenv('MESHTASTIC_SERIAL_PORT')
            or self._parser.get('Device', 'serial_port', fallback='')
        )
        return val if val else None

    # ── MeshCore device settings ──────────────────────────────────

    @property
    def meshcore_connection_type(self) -> str:
        return (
            os.getenv('MESHCORE_CONNECTION_TYPE')
            or self._parser.get('MeshCore', 'connection_type', fallback='ble')
        )

    @property
    def meshcore_ble_address(self) -> str | None:
        val = (
            os.getenv('MESHCORE_BLE_ADDRESS')
            or self._parser.get('MeshCore', 'ble_address', fallback='')
        )
        return val if val else None

    @property
    def meshcore_ble_pin(self) -> str | None:
        val = (
            os.getenv('MESHCORE_BLE_PIN')
            or self._parser.get('MeshCore', 'ble_pin', fallback='')
        )
        return val if val else None

    @property
    def meshcore_serial_port(self) -> str | None:
        val = (
            os.getenv('MESHCORE_SERIAL_PORT')
            or self._parser.get('MeshCore', 'serial_port', fallback='')
        )
        return val if val else None

    @property
    def meshcore_tcp_host(self) -> str | None:
        val = (
            os.getenv('MESHCORE_TCP_HOST')
            or self._parser.get('MeshCore', 'tcp_host', fallback='')
        )
        return val if val else None

    @property
    def meshcore_tcp_port(self) -> int | None:
        val = (
            os.getenv('MESHCORE_TCP_PORT')
            or self._parser.get('MeshCore', 'tcp_port', fallback='')
        )
        return int(val) if val else None

    # ── Filter settings ───────────────────────────────────────────

    @property
    def sender_filter(self) -> str | None:
        val = (
            os.getenv('MESHTASTIC_SENDER_FILTER')
            or self._parser.get('Filter', 'sender', fallback='')
        )
        return val if val else None

    # ── Web settings ──────────────────────────────────────────────

    @property
    def web_enabled(self) -> bool:
        env = os.getenv('MESHTASTIC_WEB_ENABLED')
        if env is not None:
            return env.lower() == 'true'
        return self._parser.getboolean('Web', 'enabled', fallback=True)

    @property
    def web_host(self) -> str:
        return (os.getenv('MESHCONSOLE_WEB_HOST')
                or self._parser.get('Web', 'host', fallback='127.0.0.1'))

    def _int(self, section: str, key: str, default: int) -> int:
        """An integer setting, tolerant of a blank or malformed value: returns
        ``default`` (with a warning) instead of raising, so one bad line in the
        config cannot crash startup or silently stop the web server."""
        raw = str(self._parser.get(section, key, fallback='')).strip()
        if not raw:
            return default
        try:
            return int(float(raw))
        except (ValueError, OverflowError):
            logger.warning(f"[{section}] {key} = {raw!r} is not a whole number; using {default}")
            return default

    @property
    def web_port(self) -> int:
        env = os.getenv('MESHCONSOLE_WEB_PORT')
        if env:
            try:
                return int(env)
            except ValueError:
                logger.warning(f"Ignoring invalid MESHCONSOLE_WEB_PORT={env!r}")
        return self._int('Web', 'port', 5055)

    # ── Logging settings ──────────────────────────────────────────

    @property
    def log_level(self) -> str:
        return self._parser.get('Logging', 'level', fallback='INFO')

    @property
    def log_file(self) -> str:
        """Log file path, resolved (see resolve_config_path). '' disables it."""
        return self.resolve_path(
            self._parser.get('Logging', 'file', fallback='meshtastic_tool.log').strip())

    @property
    def log_max_size_mb(self) -> int:
        return self._int('Logging', 'max_size', 10)

    @property
    def log_backup_count(self) -> int:
        return self._int('Logging', 'backup_count', 5)

    # ── Database settings ─────────────────────────────────────────

    @property
    def database_file(self) -> str:
        """Database path, resolved (see resolve_config_path)."""
        name = (os.getenv('MESHCONSOLE_DATABASE_FILE')
                or self._parser.get('Database', 'file', fallback='').strip()
                or 'meshtastic_messages.db')
        return self.resolve_path(name)

    # Retention (0 = keep forever)

    @property
    def db_max_age_days(self) -> int:
        return max(0, self._int('Database', 'max_age_days', 0))

    @property
    def db_messages_max_age_days(self) -> int:
        return max(0, self._int('Database', 'messages_max_age_days', 0))

    @property
    def db_max_size_mb(self) -> int:
        return max(0, self._int('Database', 'max_db_size_mb', 0))

    @property
    def db_prune_interval_seconds(self) -> int:
        return max(60, self._int('Database', 'prune_interval_seconds', 3600))

    # ── Privacy ───────────────────────────────────────────────────

    @property
    def hide_dm_from_feed(self) -> bool:
        return self._parser.getboolean('Privacy', 'hide_dm_from_feed', fallback=False)

    # ── MeshCore regions ──────────────────────────────────────────

    @property
    def region_names(self) -> list[str]:
        """Region names the operator wants recognised besides those nearby
        repeaters report."""
        return _split_list(self._parser.get('Regions', 'names', fallback=''))

    @property
    def region_ask_hours(self) -> float:
        """How often, in hours, the station asks nearby repeaters for their
        regions on its own: once a day unless set.  0: only when an operator
        asks.  Never more often than hourly."""
        value = self._parser.get('Regions', 'ask_every_hours', fallback='')
        if not str(value).strip():
            return REGION_ASK_HOURS
        try:
            hours = float(value)
        except ValueError:
            logger.warning(f"[Regions] ask_every_hours is not a number; asking every {REGION_ASK_HOURS:g} hours")
            return REGION_ASK_HOURS
        return max(1.0, hours) if hours > 0 else 0.0

    # ── MeshCore contacts ─────────────────────────────────────────

    @property
    def contacts_clear(self) -> str:
        """Whether stale contacts are taken out of the MeshCore radios'
        lists: ``'on'``, ``'report'`` (say in the log what would go, take
        nothing) or ``'off'``, which it is unless set."""
        value = str(self._parser.get('Contacts', 'clear_stale', fallback='')).strip().lower()
        if value in ('report', 'dry-run', 'dry_run', 'dryrun'):
            return 'report'
        if value in ('1', 'true', 'yes', 'on'):
            return 'on'
        if value and value not in ('0', 'false', 'no', 'off'):
            logger.warning("[Contacts] clear_stale is neither true, false nor report; contacts are left alone")
        return 'off'

    @property
    def contacts_stale_days(self) -> float:
        """Days of silence after which a contact is stale: the period after
        which the site stops listing a node, or 30, unless set.  Never less
        than a day."""
        default = float(self.hide_nodes_after_days or NODE_LIST_DAYS)
        value = str(self._parser.get('Contacts', 'stale_days', fallback='')).strip()
        if not value:
            return default
        try:
            return max(1.0, float(value))
        except ValueError:
            logger.warning(f"[Contacts] stale_days is not a number; using {default:g}")
            return default

    @property
    def contacts_keep_free(self) -> int:
        """Places kept free in a radio's list of contacts: 10 unless set.
        0: only stale contacts are ever taken out."""
        value = str(self._parser.get('Contacts', 'keep_free', fallback='')).strip()
        if not value:
            return 10
        try:
            return max(0, int(float(value)))
        except ValueError:
            logger.warning("[Contacts] keep_free is not a number; keeping 10 places free")
            return 10

    @property
    def hide_nodes_after_days(self) -> int:
        """A node neither heard nor seen relaying for this many days is left
        out of the site: its lists and maps, and the names given to the hops
        of a route.  Nothing is deleted.  0 keeps every node ever heard."""
        return node_list_days(self._parser.get('Web', 'hide_nodes_after_days', fallback=''))

    # ── Alerts ────────────────────────────────────────────────────

    @property
    def alerts(self) -> dict:
        """Settings for :class:`meshconsole.alerts.AlertManager`."""
        g = lambda k, d='': self._parser.get('Alerts', k, fallback=d)
        def _num(key, default=0.0):
            try:
                return float(g(key, str(default)) or default)
            except ValueError:
                logger.warning(f"[Alerts] {key} is not a number; ignoring")
                return default
        return {
            'enabled': self._parser.getboolean('Alerts', 'enabled', fallback=False),
            'webhook_url': g('webhook_url').strip(),
            'node_offline_minutes': _num('node_offline_minutes', 0),
            'watch_nodes': _split_list(g('watch_nodes')),
            'battery_below': _num('battery_below', 0),
            'device_disconnect': self._parser.getboolean('Alerts', 'device_disconnect', fallback=True),
            'keywords': _split_list(g('keywords')),
            'cooldown_minutes': _num('cooldown_minutes', 30),
        }

    @property
    def max_packets_memory(self) -> int:
        return self._int('Database', 'max_packets_memory', 1000)

    # ── Security settings ─────────────────────────────────────────

    @property
    def cors_enabled(self) -> bool:
        return self._parser.getboolean('Security', 'cors_enabled', fallback=False)

    @property
    def cors_origins(self) -> list[str]:
        raw = self._parser.get('Security', 'cors_origins', fallback='http://localhost,http://127.0.0.1')
        return _split_list(raw)

    @property
    def auth_password(self) -> str:
        return self._parser.get('Security', 'auth_password', fallback='')

    @property
    def auth_timeout(self) -> int:
        """Session timeout in minutes."""
        return self._int('Security', 'auth_timeout', 60)

    # ── Web server tuning ─────────────────────────────────────────

    @property
    def web_threads(self) -> int:
        """Worker threads for the built-in (waitress) server."""
        return max(4, self._int('Web', 'threads', 32))

    @property
    def sse_max_clients(self) -> int:
        """Upper bound on simultaneous live-stream (SSE) connections."""
        return max(1, self._int('Web', 'sse_max_clients', 64))

    # ── Raw parser access (for backward compat) ──────────────────

    def get(self, section: str, key: str, fallback=None):
        """Proxy to the underlying ConfigParser.get()."""
        return self._parser.get(section, key, fallback=fallback)

    def getint(self, section: str, key: str, fallback=0):
        """An integer setting, tolerant of a blank or malformed value."""
        return self._int(section, key, fallback)

    def getboolean(self, section: str, key: str, fallback=False):
        """Proxy to the underlying ConfigParser.getboolean()."""
        return self._parser.getboolean(section, key, fallback=fallback)

    # ── Feeders ───────────────────────────────────────────────────

    @property
    def feeders_enabled(self) -> bool:
        """Whether radios on other computers may post what they hear here."""
        return self._parser.getboolean('Feeders', 'enabled', fallback=False)

    def get_feeder_configs(self) -> list[dict]:
        """One device config per ``[Feeder.<name>]`` section, when
        ``[Feeders] enabled`` is on; otherwise none.

        ``<name>`` is what the feeder's packets are filed under (as
        ``feeder:<name>``), so it must not change once the feeder has posted.
        """
        if not self.feeders_enabled:
            return []
        configs = []
        for section in self._parser.sections():
            if not section.startswith('Feeder.'):
                continue
            name = section[len('Feeder.'):].strip()
            configs.append({
                'type': 'meshcore',
                'connection_type': 'feeder',
                'device_id': f'feeder:{name}',
                'feeder_name': name,
                'feeder_key': self._parser.get(section, 'key', fallback='').strip(),
                'label': self._parser.get(section, 'label', fallback='').strip(),
            })
        return configs

    # ── Multi-device configuration (v3.2.0) ──────────────────────

    def device_config_source(self) -> str:
        """Where device definitions come from: 'env', 'devices', 'auto' or 'legacy'."""
        if os.getenv('MESHCONSOLE_DEVICE_CONFIGS'):
            return 'env'
        if (self._parser.has_section('Devices')
                and self._int('Devices', 'count', 0) > 0):
            return 'devices'
        if self.backend_mode == 'auto':
            return 'auto'
        return 'legacy'

    def has_explicit_devices(self) -> bool:
        """False in ``auto`` mode, where radios are discovered rather than configured."""
        return self.device_config_source() != 'auto'

    def get_device_configs(self) -> list[dict]:
        """Return a list of device configuration dicts.

        Sources, in order of precedence:

        1. ``MESHCONSOLE_DEVICE_CONFIGS`` (JSON, set by repeated ``--device``).
        2. A ``[Devices]`` section with ``count = N`` and ``[Device.0]`` ...
           ``[Device.N-1]``.
        3. ``mode = auto``: nothing is configured; devices are detected.
        4. The legacy ``[Device]`` + ``[MeshCore]`` sections, per ``mode``.
        """
        env_configs = os.getenv('MESHCONSOLE_DEVICE_CONFIGS', '')
        if env_configs:
            try:
                parsed = json.loads(env_configs)
            except (json.JSONDecodeError, TypeError):
                parsed = None
            if isinstance(parsed, list):
                return [c for c in parsed if isinstance(c, dict)]
            # Set but unusable.  Fail closed: this variable is how devices are
            # pinned off, so a typo must never fall through to opening the
            # radios named in the config file.
            logger.error("MESHCONSOLE_DEVICE_CONFIGS is set but is not a JSON list; "
                         "configuring no devices.")
            return []

        # New-style: [Devices] section with count
        if self._parser.has_section('Devices'):
            count = self._int('Devices', 'count', 0)
            if count > 0:
                configs = []
                for i in range(count):
                    section = f'Device.{i}'
                    if not self._parser.has_section(section):
                        logger.warning(f"[Devices] count={count} but [{section}] is missing")
                        continue
                    cfg = {
                        'type': self._parser.get(section, 'type', fallback='meshtastic').strip().lower(),
                        'connection_type': self._parser.get(section, 'connection_type', fallback='tcp').strip().lower(),
                        'ip': self._parser.get(section, 'ip', fallback='') or self.device_ip,
                        'serial_port': self._parser.get(section, 'serial_port', fallback=''),
                        'ble_address': self._parser.get(section, 'ble_address', fallback=''),
                        'ble_pin': self._parser.get(section, 'ble_pin', fallback=''),
                        'tcp_host': self._parser.get(section, 'tcp_host', fallback=''),
                        'tcp_port': self._parser.get(section, 'tcp_port', fallback=''),
                        'device_id': self._parser.get(section, 'device_id', fallback=''),
                        'label': self._parser.get(section, 'label', fallback='').strip(),
                    }
                    configs.append(cfg)
                return configs

        # Legacy: build from [Device] and optionally [MeshCore]
        configs = []
        mode = self.backend_mode
        if mode == 'auto':
            return []

        if mode in ('meshtastic', 'dual'):
            configs.append({
                'type': 'meshtastic',
                'connection_type': self.connection_type,
                'ip': self.device_ip,
                'serial_port': self.serial_port or '',
                'ble_address': '',
                'ble_pin': '',
                'tcp_host': '',
                'tcp_port': '',
                'device_id': '',
            })

        if mode in ('meshcore', 'dual'):
            mc_conn = self.meshcore_connection_type
            cfg = {
                'type': 'meshcore',
                'connection_type': mc_conn,
                'ip': '',
                'serial_port': self.meshcore_serial_port or '',
                'ble_address': self.meshcore_ble_address or '',
                'ble_pin': self.meshcore_ble_pin or '',
                'tcp_host': self.meshcore_tcp_host or '',
                'tcp_port': str(self.meshcore_tcp_port) if self.meshcore_tcp_port else '',
                'device_id': '',
            }
            configs.append(cfg)

        return configs
