# MeshConsole Raspberry Pi image

Turn a Raspberry Pi into a MeshConsole box: write the image to a memory card, plug in your radios, switch on. There is nothing to install and nothing to type.

It works on the Raspberry Pi 3, 4, 5 and Zero 2 W.

## Quick start

1. **Write the image to a microSD card** (8 GB or larger). Download `meshconsole-<version>-rpi-arm64.img.xz` from the [releases page](https://github.com/m9wav/MeshConsole/releases), open [Raspberry Pi Imager](https://www.raspberrypi.com/software/), choose **Use custom** as the operating system and pick the file you downloaded. You do not need to change any settings in the Imager.
2. **Plug in and switch on.** Put the card in the Pi, plug your Meshtastic and/or MeshCore radios into its USB ports, and connect the power. If you have a network cable, plug that in too. The first start takes a couple of minutes.
3. **Open the dashboard.**
   - With a network cable: open **http://meshconsole.local/** on a phone or computer on the same network.
   - Without one: set up Wi-Fi from your phone, as described next.

Radios are found automatically, including ones you plug in later.

## Setting up Wi-Fi from your phone

When the Pi has no network, it creates its own small Wi-Fi network so that you can tell it which one to join.

1. Wait about a minute after the Pi has started, then look at the Wi-Fi networks on your phone. Join **MeshConsole-Setup**. The password is **meshconsole**.
2. Your phone should open the setup page by itself (it may first show "Sign in to network"). If nothing opens, start your browser and go to **http://10.42.0.1/**
3. Choose your own Wi-Fi network from the list, type its password, check that the country is right, and press **Connect**. If your network hides its name, choose **Other network…** and type the name.
4. MeshConsole-Setup now disappears: the Pi is joining your network. Connect your phone to your own Wi-Fi again and open **http://meshconsole.local/**
5. If MeshConsole-Setup comes back within a minute, the Pi could not join, usually because of a mistyped password. Join MeshConsole-Setup again; the page tells you what went wrong and lets you try again.

Good to know:

- Your phone may warn that MeshConsole-Setup has no internet. That is expected; stay connected.
- **No Wi-Fi where the Pi lives?** You can use MeshConsole without any: join MeshConsole-Setup and open **http://10.42.0.1:8080/**
- If `http://meshconsole.local/` does not open (some Android phones and Windows computers cannot look up `.local` names), use the Pi's IP address instead. Your router lists it among the connected devices; a screen plugged into the Pi shows it too.
- If the Pi later loses its network for about two minutes (a new router, a move), MeshConsole-Setup appears again. Networks it already knows are remembered and retried every five minutes while nobody is using the setup network, so after a power cut it finds its way back on its own.
- Plug in a network cable at any time and the setup network goes away.

## Choosing the dashboard password

The first time you open the dashboard it asks you to choose an operator password. Looking at the mesh never needs a password. Sending messages, traceroutes, changing channels, exports and reading direct messages do, and stay switched off until a password exists.

Choose it straight away: until then, whoever opens the dashboard first on your network gets to choose it.

## Optional: settings before the first start

Everything above works without this. If you would rather prepare the card in advance, put it in a computer after writing the image. A small drive called **bootfs** appears; open `meshconsole.txt` on it with any text editor and fill in what you need. Type each value straight after the `=`, without quotes.

| Line | What it does |
|---|---|
| `WIFI_SSID=` `WIFI_PASSWORD=` `WIFI_COUNTRY=` | Join this Wi-Fi network straight away, with no phone setup. The country is a two-letter code such as `GB`, `US` or `DE`. |
| `WEB_PASSWORD=` | Set the dashboard password here instead of in the browser. |
| `SSH_PASSWORD=` | Switch on remote login (SSH) for people who want a command line: `ssh pi@meshconsole.local`. Left empty, nobody can log in to the Pi at all. |
| `HOSTNAME=` | Rename the Pi; the dashboard moves to `http://<name>.local/`. |
| `HOTSPOT_SSID=` `HOTSPOT_PASSWORD=` | Rename the setup network or give it your own password. |
| `WEB_PORT=` `RETENTION_DAYS=` | Dashboard port (80) and days of packet history to keep (30; chat is always kept). |

The file is read once, the first time the Pi starts, and the passwords are erased from it afterwards. One exception: `SSH_PASSWORD=` also works later, so you can switch SSH on after all by filling it in and restarting the Pi.

Settings made with Raspberry Pi Imager's own customisation (Wi-Fi, user name, SSH, hostname) are respected as well; a hostname chosen there wins over `HOSTNAME=`.

## Forgot the dashboard password?

Switch the Pi off, put its card in a computer, and create an empty file called `reset-password` on the **bootfs** drive (`reset-password.txt` works too). Put the card back and switch on. The dashboard asks you to choose a new password, and the file is removed.

From a command line: `sudo meshconsole reset-password && sudo systemctl restart meshconsole`

## Where things are

| | |
|---|---|
| Dashboard | `http://meshconsole.local/` (port 80) |
| Wi-Fi setup network | **MeshConsole-Setup**, password **meshconsole**; setup page `http://10.42.0.1/`, dashboard `http://10.42.0.1:8080/` |
| Settings read at the first start | `meshconsole.txt` on the card's `bootfs` drive (`/boot/firmware/` on the Pi) |
| MeshConsole configuration | `/etc/meshconsole/config.ini` |
| Packets, chat and logs | `/var/lib/meshconsole/` |
| Saved Wi-Fi networks | NetworkManager: `nmcli connection show` |
| Services | `meshconsole` (the dashboard), `meshconsole-netsetup` (Wi-Fi setup), `meshconsole-firstboot` (reads `meshconsole.txt`) |

## Day to day, from a command line

You need `SSH_PASSWORD=` (see above) or a keyboard and screen on the Pi.

```bash
sudo systemctl status meshconsole        # is it running?
journalctl -u meshconsole -f             # watch the log
sudoedit /etc/meshconsole/config.ini     # change settings
sudo systemctl restart meshconsole       # apply them

meshconsole-netsetup --status            # Wi-Fi setup: online, hotspot, ...
journalctl -u meshconsole-netsetup       # what it did and why
sudo nmcli device wifi connect "NAME" password "PASSWORD"    # join a network by hand
nmcli connection show                    # networks the Pi remembers
sudo nmcli connection delete "NAME"      # forget one

# upgrade MeshConsole
sudo /opt/meshconsole/venv/bin/pip install -U "meshconsole[all]"
sudo systemctl restart meshconsole
```

To pin specific radios rather than auto-detecting, add a `[Devices]` section to the configuration using `/dev/serial/by-id/...` paths (see `config.example.ini` in the repository). Bluetooth MeshCore radios work too: set `connection_type = ble` and `ble_address` for the device.

The setup network uses a password that is printed in this README, so anyone nearby can join it while it is up, open the dashboard and choose which Wi-Fi network the Pi joins. For a Pi in a public place, set `HOTSPOT_PASSWORD=` before the first start (later: `HOTSPOT_PASSWORD=...` in `/etc/meshconsole/netsetup.conf`, then `sudo systemctl restart meshconsole-netsetup`). To switch the setup network off for good: `sudo touch /etc/meshconsole/netsetup.disabled && sudo systemctl stop meshconsole-netsetup`.

---

## For builders

### Building the image

You need Docker; the build runs on Linux and macOS.

```bash
python3 -m build --wheel        # produces dist/meshconsole-<version>-py3-none-any.whl
pi-image/build.sh               # or: pi-image/build.sh path/to/meshconsole.whl
```

The result is `pi-image/out/meshconsole-<version>-rpi-arm64.img.xz` with a `.sha256` beside it. On an x86-64 machine, enable arm64 emulation once first:

```bash
docker run --privileged --rm tonistiigi/binfmt --install arm64
```

`build.sh` starts a privileged arm64 Debian container and runs `customize.sh`, which:

1. downloads the pinned Raspberry Pi OS Lite (64-bit) image and verifies its SHA-256;
2. grows the root filesystem by 1 GB (the Pi expands it to fill the card on first boot);
3. installs the MeshConsole wheel with both radio backends into a virtualenv at `/opt/meshconsole/venv`, and the `meshconsole` service account (in `dialout`, `plugdev` and `bluetooth`);
4. checks that NetworkManager, dnsmasq-base, nftables, iw and rfkill are present (the pinned base image ships all of them, so nothing is added; anything missing would be installed and reported);
5. installs the files in `files/`, sets the hostname to `meshconsole`, turns off Raspberry Pi OS's "create a user" wizard and enables a normal login prompt in its place;
6. smoke-tests the result and fails the build if anything is wrong: the systemd units verify and the boot sequence has no ordering cycles, the Wi-Fi setup program compiles and renders its page, the configuration parses, the first-boot script leaves an untouched image alone, and MeshConsole starts inside the image and answers on its web port;
7. stops anything still running inside the image, unmounts it, checks the root filesystem with `e2fsck` and compares the installed files with the originals, so that what is compressed is what a Pi will read;
8. compresses the image.

To move to a newer Raspberry Pi OS release, update `BASE_URL` and `BASE_SHA256` at the top of `customize.sh`. Tagged releases build and publish the image automatically (`.github/workflows/release.yml`).

### What is in `files/`

| File | Installed as | Purpose |
|---|---|---|
| `meshconsole.service` | systemd unit | MeshConsole itself, hardened, as the unprivileged `meshconsole` user |
| `config.ini` | `/etc/meshconsole/config.ini` | Appliance defaults: auto-detect radios, port 80, 30 days of history, password chosen in the browser (`first_run_setup = true`) |
| `meshconsole.txt` | boot partition | The optional settings file described above |
| `meshconsole-firstboot`, `.service` | `/usr/local/sbin/` | Runs early on every boot, after cloud-init and before NetworkManager and SSH. First boot: applies `meshconsole.txt` (Wi-Fi as a root-only NetworkManager keyfile, SSH, hostname, dashboard and hotspot settings) and erases the passwords from it. Every boot: `reset-password` file, late `SSH_PASSWORD=` |
| `meshconsole-netsetup`, `.service` | `/usr/local/sbin/` | The Wi-Fi setup daemon: one Python file, standard library only |
| `meshconsole-captive.conf` | `/etc/NetworkManager/dnsmasq-shared.d/` | On the hotspot, every DNS name resolves to the Pi, so phones open the setup page |
| `meshconsole-cli` | `/usr/local/bin/meshconsole` | The `meshconsole` command with the appliance's configuration, run as the service user |
| `meshconsole.issue`, `motd` | `/etc/issue.d/`, `/etc/motd` | Dashboard address above the login prompt; a cheat sheet after login |
| `99-meshconsole-usb.rules` | udev | Stops USB radios being auto-suspended |

### How the Wi-Fi setup daemon behaves

- It only acts on Wi-Fi it can see: with no Wi-Fi device it exits quietly. It unblocks the radio (Raspberry Pi OS blocks it until a country is set).
- 45 seconds after start with no usable connection (Ethernet or Wi-Fi with an IPv4 address), it scans, then starts the hotspot: an in-memory NetworkManager profile `meshconsole-setup` (WPA2, channel 6, `ipv4.method shared`, 10.42.0.1/24), which is never saved to disk and never auto-connects.
- While the hotspot is up, its own nftables table `ip meshconsole_netsetup` redirects port 80 on the hotspot interface to the setup page (port 8099, bound to 10.42.0.1 only) and port 8080 to the dashboard. The page answers only clients in 10.42.0.0/24, acts only on `POST /connect`, and answers every other host name or captive-portal probe with a redirect to `http://10.42.0.1/`.
- On Connect it replies at once, then takes the hotspot down, sets the country (`raspi-config nonint do_wifi_country`), and joins with an explicit NetworkManager profile. On failure it deletes that profile, remembers the reason and brings the hotspot back.
- Online, it does nothing but watch. After 2 minutes without a connection the hotspot returns. While the hotspot has no clients and the page has not been used for 2 minutes, it is paused for up to 45 seconds every 5 minutes to retry the saved networks.
- `systemctl stop` removes the nftables table and the hotspot. State is in `/run/meshconsole-netsetup.json`; everything is logged to the journal, never a password.
- The timings can be changed with `Environment=MESHCONSOLE_NETSETUP_GRACE=`, `_LOSS=`, `_RETRY=` and `_RETRY_WINDOW=` (seconds) in a systemd drop-in.

### Tests

```bash
python3 -m pytest pi-image/tests -q
```

runs in about 15 seconds on any machine, without root or a network. The daemon is tested against a fake `nmcli`/`nft`/`iw`/`rfkill` (state machine, exact command lines, parsing, the portal over real HTTP, form validation, hostile network names, clean-up on SIGTERM). The first-boot script is run for real inside a `debian:trixie-slim` container; those tests are skipped when Docker or that image is missing (`docker pull debian:trixie-slim`).

```bash
pi-image/tests/integration/hwsim-vm.sh all
```

is the end-to-end test: on an arm64 machine with QEMU it boots a throwaway Debian 13 virtual machine with three simulated radios (`mac80211_hwsim`): a home router, the appliance and a phone. It then runs the real daemon against real NetworkManager, dnsmasq, nftables, hostapd and wpa_supplicant: hotspot, DHCP, DNS, captive-portal probes, wrong and right password, loss of the network, self-healing, Ethernet, clean stop, and a Wi-Fi network pre-set through `meshconsole.txt`. It takes about 12 minutes and deletes the machine afterwards; `tests/integration/example-run.txt` is the output of a passing run.
