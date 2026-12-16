<p align="center">
  <img src="https://raw.githubusercontent.com/m9wav/MeshConsole/main/logo.png" alt="MeshConsole" width="400"/>
</p>

<p align="center">
  <strong>A live web console, packet logger and CLI for Meshtastic and MeshCore mesh radio networks.</strong>
</p>

<p align="center">
  <a href="https://pypi.org/project/meshconsole/"><img src="https://img.shields.io/pypi/v/meshconsole.svg?v=4.26.0" alt="PyPI"></a>
  <a href="https://pypi.org/project/meshconsole/"><img src="https://img.shields.io/pypi/pyversions/meshconsole.svg?v=4.26.0" alt="Python versions"></a>
  <a href="https://github.com/m9wav/MeshConsole/actions/workflows/ci.yml"><img src="https://github.com/m9wav/MeshConsole/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/m9wav/MeshConsole/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT licence"></a>
  <a href="https://m9wav.uk/">m9wav.uk</a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/m9wav/MeshConsole/main/docs/screenshots/live.png" alt="MeshConsole live packet view" width="900"/>
</p>

See it running: [mesh.m9wav.uk](https://mesh.m9wav.uk/) (Devon) and [mesh.g1dva.net](https://mesh.g1dva.net/) (Manchester).

---

## What's new in 4.0

Version 4 is a rebuild from the radio drivers up to the pixels.

- **A new interface.** Dense, fast and dark by default (there's a light theme too), with a command palette (`Ctrl`/`⌘`+`K`), a layout that works properly on a phone, and a link for every view and filter. Click any node name, anywhere, for its details, telemetry history and neighbours.
- **Five places instead of eleven tabs:** Live, Chat (channels and direct messages together), Nodes, Topology (map, backbone, graph and the Mesh Cinema replay) and Stats, plus Tools for traceroute, flood adverts, export and alerts.
- **Private things stay private.** Direct messages are never sent to visitors who aren't signed in. Sending is switched off until you set a real password. Everything shown on screen is escaped, because node names and messages come from strangers on the air.
- **It stays up.** Each radio is supervised separately: one that's unplugged or misbehaving is retried with backoff while the others carry on, and the dashboard starts even with no radio attached.
- **The database stops growing.** Optional retention prunes old packets in the background while keeping chat history and every node's last known position.
- **Alerts.** Get a webhook (Discord, Slack or plain JSON) when a node you care about goes quiet, a battery runs low, one of your radios drops, or a keyword appears in a channel.
- **A Raspberry Pi image.** Flash it, plug in a radio, open `http://meshconsole.local/`. No network cable? It walks you through Wi-Fi from your phone.
- **New in 4.3:** public MeshCore channels your radios overhear but are not on now sit in the one Chat list beside your own and open read-only as a normal conversation — decoded from the channel's public name, never transmitting. Channels with a private key are shown only as activity.

Upgrading from 3.x? Your `config.ini` and database work as they are; see [Upgrading](#upgrading-from-3x).

Full details are in the [changelog](https://github.com/m9wav/MeshConsole/blob/main/CHANGELOG.md).

---

## Install

```bash
pip install "meshconsole[all]"        # Meshtastic and MeshCore
pip install "meshconsole[meshtastic]" # just Meshtastic
pip install "meshconsole[meshcore]"   # just MeshCore
```

Python 3.10 or newer. Or from source:

```bash
git clone https://github.com/m9wav/MeshConsole.git
cd MeshConsole
pip install -e ".[all]"
```

Prefer an appliance? Use the [Raspberry Pi image](#raspberry-pi-image).

## Quick start

Plug in your radio(s) and run:

```bash
meshconsole serve
```

Then open **http://localhost:5055**. With no configuration MeshConsole looks at your USB serial ports, works out which are Meshtastic and which are MeshCore, and connects to all of them.

To send messages or run traceroutes from the browser, set a password first:

```bash
cp config.example.ini config.ini
# edit config.ini → [Security] auth_password = something-only-you-know
```

Until you do, MeshConsole is a read-only monitor.

### Being explicit about radios

```bash
# Meshtastic over USB, on a specific port
meshconsole listen --usb --port /dev/ttyACM0 --web

# Meshtastic over the network
meshconsole listen --ip 192.168.1.100 --web

# MeshCore over serial or Bluetooth
meshconsole listen --backend meshcore --mc-serial /dev/ttyUSB0 --web
meshconsole listen --backend meshcore --mc-ble "AA:BB:CC:DD:EE:FF" --web

# Any mix of radios
meshconsole listen --web \
  --device meshtastic:usb:/dev/ttyACM0 \
  --device meshtastic:tcp:192.168.1.100 \
  --device meshcore:usb:/dev/ttyUSB0
```

### Other commands

```bash
meshconsole listen --usb --verbose                         # console output, no web UI
meshconsole nodes --usb                                    # nodes your radio knows
meshconsole send --usb --dest '!12345678' --message "hi"   # send a message
meshconsole traceroute --usb --dest '!12345678'            # trace a route
meshconsole export --format csv                            # dump recent packets
meshconsole db info                                        # database size and date range
meshconsole db prune --days 30                             # delete old packets now
meshconsole db compact                                     # give disk space back (service stopped)
meshconsole hash-password                                  # make an auth_password_hash
meshconsole reset-password                                 # forget a password chosen in the browser
meshconsole feeder --url https://station.example ...       # post what a radio here hears to a station elsewhere
meshconsole feeder-key                                     # make a key for a feeder
```

To use a configuration file somewhere else, put `--config` before the command, as in `meshconsole --config /etc/meshconsole/config.ini serve`, or set the `MESHCONSOLE_CONFIG` environment variable.

## The dashboard

| | |
|---|---|
| ![Topology map](https://raw.githubusercontent.com/m9wav/MeshConsole/main/docs/screenshots/topology.png) | ![Chat](https://raw.githubusercontent.com/m9wav/MeshConsole/main/docs/screenshots/chat.png) |
| ![Stats](https://raw.githubusercontent.com/m9wav/MeshConsole/main/docs/screenshots/stats.png) | ![Node details](https://raw.githubusercontent.com/m9wav/MeshConsole/main/docs/screenshots/node.png) |

- **Live** shows every packet as it arrives, one line each. A packet heard more than once (by two of your radios, or again from each repeater that passed it on) is still one line, with a count that opens every time it was heard: which radio, from which repeater, how strongly. Filter by network, radio, packet type or node; the filter lives in the address bar, so you can bookmark or share it. **Positions** lists positions from both networks (Meshtastic position packets and the MeshCore adverts that carry coordinates), and **All but requests & routing** hides the relayed chatter a MeshCore radio overhears. Click a row for the decoded packet, its route with per-hop confidence, a map if it carries a position, and the raw JSON. **Expand maps** puts a map under every position packet in the list itself. Group chat a MeshCore radio overhears on channels it is not on is shown too, with the channel named when it is a public channel MeshConsole recognises.
  - Packets a MeshCore radio overhears between other nodes are shown with their real ends, not as traffic from your station. An info request carries its caller's key, so the caller is certain. Requests and replies name each end by a single byte, so MeshConsole shows the most likely node in italics with a `?`, and the details say how sure the match is.
- **Chat** holds channels and direct messages. Channels from Meshtastic and MeshCore are kept apart even when they share a name. Public MeshCore channels your radios hear but are not on sit in the same list and read just like your own: the same rows, the same messages, the sender's name a node you can click. The one difference is that you cannot send on them, and only the signed-in operator is shown that. Several hundred are recognised out of the box — everyday subjects such as `#weather`, `#news` and `#hamradio`, and places across the UK from nations and counties down to towns, in the spellings channels really use. A channel somebody names in channel chat ("we're on `#our-net`") is recognised from then on too, and remembered between restarts. Only real traffic is ever listed: a channel appears once a message is heard on it. You can add, leave out or stop learning channels in `[Channels]`. Each channel lists who has been on it in the last seven days, and a message's hop count opens the way it took to reach you: the repeaters it passed through, drawn on a map as far as they can be named. Direct messages need a login.
- **Nodes** is a sortable, searchable table of the nodes heard in the last 30 days, with honest online, quiet and offline states. A repeater seen passing packets on counts as heard, whether or not its own announcements reach the station. A node silent for longer is left out of the whole site (the table, the map and graph, search, the counts and the names given to the hops of a route), but nothing is deleted: it is listed again as soon as it is heard, and still opens from a packet or message of its own. `hide_nodes_after_days` under `[Web]` changes the period, and `0` keeps every node ever heard. Click a node name anywhere for its details: last heard, where it is on the map, telemetry history and recent packets. A switch at the head of the page turns it to the nodes that have **gone quiet**, with how many there are on the switch itself: the nodes silent for longer than is normal for them, each held to its own pattern of the month before. A repeater that is passing packets on is not quiet however rarely it announces itself; when many nodes fall silent within the same few hours the list says so, since that usually means a repeater the station depends on has stopped; and a repeater that still announces itself but has all but stopped passing packets on is named.
- **Topology** has four modes: a clustered **map** with link lines and live packet trails, the **backbone**, a force-directed **graph** of MeshCore routes with neighbourhood focus, and **Cinema**, which replays any time window of mesh activity. A trail, in a film or live on the map, goes only through repeaters whose identity the paths seen so far confirm, and only to positions radio could have reached in the hops between: a node that says it is in the Arctic is not drawn there. The backbone shows only the busiest trunks between MeshCore repeaters, each as thick as the traffic it carried in the last hour, six hours or day. Packets cross it as you watch, the list beside it ranks the trunks and counts along, and any repeater opens with a click. A packet is counted on a trunk only when the repeaters at both ends are known, so the figures are a floor and never a guess. If your MeshCore radio gives no position, set one under `[Station]` to draw the trunks that end at your station.
- **Stats** covers packet rates, traffic by type, the split between networks, each radio's own telemetry, and the state of the database.
- **Tools** (login required) has traceroute with a hop-by-hop result, MeshCore flood adverts, export to JSON or CSV, and recent alerts. **Regions** shows the MeshCore regions around you. A MeshCore sender can keep a message inside a region, and a repeater passes it on only when that region is set on it. Your radio hears such a message whenever one reaches it, whatever the region, but a packet carries only a code made from the region's name. So once a day the station asks the repeaters its radio can reach directly which regions they pass on: one short call that no repeater passes on, then one request to each of up to eight repeaters. Nothing on the radio is changed and it goes on receiving meanwhile. The page lists the regions, busiest first over the last seven days, the channels heard in each (each a way into its chat), the messages sent to a region with a filter by region, and what each repeater said. Chat and the packet panel say which region a message was sent to. Anyone can read the page; asking on the spot needs a login. `ask_every_hours` under `[Regions]` changes how often the station asks, and `0` stops it.

It installs as an app on phones and desktops (it's a PWA), and all its scripts, fonts and map code are served by MeshConsole itself. Only map tiles come from elsewhere (OpenStreetMap). Those requests tell OpenStreetMap the dashboard's address (scheme and host, which its usage policy requires) and nothing else.

## Configuration

Copy `config.example.ini` to `config.ini`. Every key is optional and the example file documents all of them. The ones you're most likely to want:

```ini
[Backend]
mode = auto            # find radios on USB, and keep looking for new ones

[Web]
host = 0.0.0.0         # listen on the network, not just this machine
port = 5055

[Security]
auth_password = pick-something

[Database]
max_age_days = 30      # keep a month of packets (0 = forever, the default)
```

A MeshCore radio's contact list fills up (350 nodes on most boards), and a full radio takes no new node, so that node cannot be messaged, nor a repeater asked for its regions. `[Contacts] clear_stale = true` has the station take out the contacts it has not heard for 30 days, a few times a day, keeping ten places free. Favourites and nodes you have exchanged direct messages with are never taken out. It is off unless you set it, and `clear_stale = report` only says in the log what would go.

### Naming radios explicitly

For a permanent installation, list the radios. On Linux use the `/dev/serial/by-id/` names: `ttyACM0`-style numbers change when devices are re-plugged.

```ini
[Devices]
count = 2

[Device.0]
type = meshtastic
connection_type = usb
serial_port = /dev/serial/by-id/usb-Espressif_Systems_LilyGo_TBeam-S3-Core_XXXX-if00
device_id = roof-meshtastic

[Device.1]
type = meshcore
connection_type = usb
serial_port = /dev/serial/by-id/usb-Silicon_Labs_CP2102_USB_to_UART_Bridge_Controller_0001-if00-port0
device_id = roof-meshcore
label = Roof MeshCore
```

`label` is optional: what MeshConsole calls that radio on screen (in the radio lists of Tools, Stats, alerts and the health report). Without one a radio goes by its own name. It does not rename the radio: the name it has on the mesh, and so in the node list, on the map and against its messages, stays as it is.

When radios are listed like this, MeshConsole never touches any other serial port. The older single-radio `[Device]` / `[MeshCore]` sections still work.

### A radio on another computer (feeders)

A MeshCore radio does not have to be plugged into the station. Another computer can listen to one and post each frame it hears to the station, which then shows that radio as one more of its own: its packets in Live and Packets under its name, its copies with their own SNR and RSSI, its count on Stats. This is off until you turn it on.

On the station, make a key and name the feeder:

```bash
meshconsole feeder-key        # prints a new key
```

```ini
[Feeders]
enabled = true

[Feeder.shed]
label = Shed radio
key = <the key>
```

On the other computer, install MeshConsole (`pip install "meshconsole[meshcore]"`), put the key in a file only you can read, and run:

```bash
meshconsole feeder --url https://station.example --key-file feeder.key --usb /dev/ttyACM0
```

`--tcp HOST:PORT` and `--ble ADDRESS` reach a companion radio the other ways. `--stdin` takes frames from any other receiver as lines of JSON, one frame a line: `{"hex": "<the frame>", "snr": -5.25, "rssi": -101}` (`snr`, `rssi` and `t`, the Unix time it was heard, are optional; a line with `"rpt": false`, a frame its own receiver would not pass on, is left out).

What to know:

- **A feeder only listens.** Nothing can be sent through it, and it is never offered where you choose a radio to send from. On the other computer the radio is asked who it is and nothing else: its clock, contacts, channels and waiting messages are left alone.
- **The key is the feeder.** Whoever holds it can add packets to the station's log under that feeder's name, so keep it like a password, give each feeder its own, and use `https`. `meshconsole feeder` will not send a key over plain `http` unless told to with `--allow-http`.
- **Only what a radio hears is taken.** A post holds the frames as they came off the air, how well each was heard and how long ago. Names, positions and the rest are worked out on the station from the frame's own bytes, as for a radio on a cable. Posts are limited to what one radio could hear.
- **A feeder that stops posting** shows as not connected. The station is not reported as unwell for it. Frames wait on the other computer for up to two minutes if the station cannot be reached; after that they are dropped, not filed late.
- **A feeder posts only while it has something to listen to.** With nothing heard it says it is there once a minute, but only while its radio's link is up or, with `--stdin`, while the program piped in is running (from its first line of output, or once it has stayed 20 seconds). A receiver that cannot start therefore shows as "not posting" after three minutes. And posting is not hearing: the radios' list in the strip and the Stats page say when each radio last heard a packet.
- **A feeder is taken to be at the station.** On the maps a route ends at the station whichever radio heard the packet, so a feeder some way off will draw the last leg of a route to the wrong place.
- **A message on one of the station's own channels that only a feeder heard** is logged as a packet but does not join that channel in Chat, as for any radio here that is not on the channel. Direct messages a feeder overhears are not logged at all, as for any radio.
- **MeshCore only**, and the name after `Feeder.` is what its packets are stored under: do not change it later.

A station can also have no radio of its own and take everything from feeders: set `mode = feeders` under `[Backend]`.

### Who can do what

| | Not signed in | Signed in |
|---|---|---|
| Live feed, channels, nodes, map, graph, stats | yes (unless `public_read = false`) | yes |
| Direct messages | never | yes |
| Send messages, traceroute, flood advert, ask repeaters for their regions, rename channels | no | yes |
| Export, alerts | no | yes |

With no password set (or the placeholder `changeme`), the signed-in column is simply unavailable. If the machine really is only reachable by you, `allow_unauthenticated_send = true` turns the password off entirely.

To avoid keeping the password in the file, run `meshconsole hash-password` and use `auth_password_hash` instead.

On a box that only your own network can reach, `first_run_setup = true` lets the first person to open the dashboard choose the operator password in the browser (this is how the Raspberry Pi image works). It can be changed later under Settings, and `meshconsole reset-password` clears it. Leave it off for anything reachable from the internet.

### Alerts

```ini
[Alerts]
enabled = true
webhook_url = https://discord.com/api/webhooks/...
watch_nodes = !a1b2c3d4, mc:a1b2c3d4e5f6
node_offline_minutes = 60
battery_below = 20
keywords = help, emergency
```

Recent alerts also appear under Tools → Alerts.

## Running it properly

### Behind a reverse proxy

The built-in server (`meshconsole serve`) is fine for production. Put nginx or Caddy in front for HTTPS and tell MeshConsole there's one proxy, so that it sees real client addresses:

```ini
[Web]
host = 127.0.0.1
port = 5055
trusted_proxies = 1
```

A Caddyfile is one line: `mesh.example.org { reverse_proxy 127.0.0.1:5055 }`.

If the port can also be reached without going through the proxy (a forwarded port, say), add `trusted_proxy_ips = <the proxy's address>` so that only the proxy is believed about who the visitor is.

### As a service

```ini
# /etc/systemd/system/meshconsole.service
[Unit]
Description=MeshConsole
After=network.target

[Service]
User=meshconsole
SupplementaryGroups=dialout
WorkingDirectory=/opt/meshconsole
ExecStart=/opt/meshconsole/venv/bin/meshconsole serve
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

### With gunicorn

If you'd rather use gunicorn, there's a WSGI entry point. Use exactly one worker, because the process owns the radios:

```bash
pip install gunicorn
gunicorn --workers 1 --threads 32 --bind 127.0.0.1:5055 meshconsole.wsgi:application
```

Each open browser tab holds one thread for live updates, so keep `[Web] sse_max_clients` comfortably below `--threads`.

## Raspberry Pi image

A ready-made image for 64-bit Raspberry Pi boards (3, 4, 5, Zero 2 W) is attached to each [release](https://github.com/m9wav/MeshConsole/releases). Nothing to install, nothing to type.

1. Write `meshconsole-<version>-rpi-arm64.img.xz` to a microSD card with [Raspberry Pi Imager](https://www.raspberrypi.com/software/) (choose "Use custom"). No Imager settings are needed.
2. Plug in your radio(s) and power up.
3. **With a network cable:** open **http://meshconsole.local/**.
   **Without one:** after about a minute the Pi creates its own Wi-Fi network, **MeshConsole-Setup** (password `meshconsole`). Join it from your phone, pick your home network on the page that opens, and type its password. Then open **http://meshconsole.local/**.
4. The dashboard asks you to choose an operator password the first time you open it.

Radios are found automatically, including ones plugged in later. If the Pi ever loses its network, the setup network comes back so you can point it at a new one. A month of packets is kept so the card doesn't fill up, and no Wi-Fi at all is fine too: join MeshConsole-Setup and use `http://10.42.0.1:8080/`.

Prefer to prepare the card in advance, or want SSH? Edit `meshconsole.txt` on the card's boot drive. That, forgotten passwords and how to build the image yourself are covered in [pi-image/README.md](https://github.com/m9wav/MeshConsole/blob/main/pi-image/README.md).

## Upgrading from 3.x

```bash
pip install -U "meshconsole[all]"
```

Your `config.ini` and database carry over untouched. Things to know:

- **Hard-refresh the browser once** if the old interface still appears; it was cached aggressively.
- **Sending needs a real password.** If `auth_password` is empty or `changeme`, transmit features are now disabled rather than open.
- **Direct messages are hidden from signed-out visitors**, everywhere. Export also needs a login now.
- **Behind a proxy, set `[Web] trusted_proxies = 1`**, otherwise every visitor looks like the same client to the login and send rate limits.
- **gunicorn users:** the entry point is now `meshconsole.wsgi:application`. A `wsgi.py` copied from an older version should be replaced with that; raise `--threads` to about 32.
- **The standalone `meshconsole.py` script is gone.** Use the installed `meshconsole` command.
- **Retention is off by default**, so nothing is deleted unless you set `max_age_days`. After a first prune of a large old database, run `meshconsole db compact` once (with the service stopped) to shrink the file.
- **Python 3.10+** is required.

## Files

By default, in the directory you run it from:

- `meshtastic_messages.db` holds every packet and message (SQLite). The `packets` table carries the full raw packet, compressed, with `backend` and `device_id` columns saying which radio heard it.
- `meshtastic_tool.log` is the log, rotated automatically.

Both paths can be changed in `config.ini`.

## Troubleshooting

**No radios found.** Check the device appears as a serial port (`ls /dev/serial/by-id/` on Linux, `ls /dev/cu.usb*` on a Mac) and that your user may open it (on Linux, be in the `dialout` group). Make sure the backend libraries are installed: `pip install "meshconsole[all]"`. Then name the port explicitly to narrow it down.

**Meshtastic over the network won't connect.** Wi-Fi must be enabled on the radio; it listens on TCP port 4403.

**MeshCore won't connect.** The radio needs the MeshCore *companion* firmware. For Bluetooth, check it's in range and not connected to a phone.

**"Sending is disabled".** Set `[Security] auth_password` to something other than `changeme` and restart.

**Still seeing the old interface after upgrading.** Hard-refresh (`Ctrl`/`⌘`+`Shift`+`R`).

**Maps show "403 Access blocked".** OpenStreetMap refuses map tiles to browsers that send no Referer. Upgrade to 4.1.1 or later. If it still happens, a privacy extension, an antivirus "anti-tracking" feature or a browser setting is removing the Referer; allow it for `tile.openstreetmap.org`.

**The dashboard is up but a radio shows as down.** That's by design: MeshConsole keeps retrying in the background. The log says why.

**Memory use on Linux.** MeshConsole limits the C library's memory pools to two and returns unused memory to the system every five minutes. To turn that off, set `MESHCONSOLE_MEMORY_TUNING=0` in the service's environment; a `MALLOC_ARENA_MAX` you set yourself is respected.

## Development

```bash
pip install -e ".[all,dev]"
python -m pytest
```

The front end is plain ES modules under `src/meshconsole/static/` with no build step: edit and reload. `static/js/views/README.md` describes how views are put together.

## Licence

MIT. Do whatever you want with it.

---

Built by [M9WAV](https://m9wav.uk/). If you find bugs or have ideas, [open an issue](https://github.com/m9wav/MeshConsole/issues).
