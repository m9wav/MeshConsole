# Changelog

## 4.27.0 (2026-12-16)

### Added

- **"Probably online" for a repeater seen relaying.** A repeater can go days without announcing itself while quietly passing other stations' traffic on. Opening such a node used to read "Offline" (the panel judged it from direct sightings only) even while the nodes list — which already counts a relay sighting — showed it alive. The panel now takes the fresher of the two: when that is a relay sighting it reads "Probably online — seen relaying traffic …", otherwise Online/Quiet/Offline as before. `/api/node` returns `last_relayed` alongside `last_seen` (kept apart, so `last_seen` stays what the node itself sent).

### Fixed

- **A near-antipodal node no longer stops route decoding.** A great-circle distance could round just past its domain and raise, which silently halted route learning for every packet until that node's position changed.
- **The live dashboard recovers from a refused stream reconnect.** If the live-update stream was refused on reconnect (the per-address cap, or the server restarting behind a proxy), the page stayed on "Reconnecting" and polled every few seconds indefinitely; it now retries the stream and recovers. A response whose body stalls after its headers is also no longer able to freeze the Live, Stats and node refreshes.
- **Signing out clears private messages from Live at once.** Direct-message text already loaded into the Live list stayed on screen after sign-out until a reload; it is now cleared immediately.
- **Things that only grew are bounded.** Channel-directory names replace per feed instead of piling up; the MeshCore contact table and the sightings index are capped and pruned, so a stream of adverts can no longer grow memory and slow every decode over a long uptime.
- **`db prune --messages-days N` now deletes messages.** It previously reported success and removed nothing.
- **Config and startup are more forgiving.** A blank or malformed numeric setting falls back to its default with a warning instead of killing the web server or crash-looping startup, and a malformed `MESHCONSOLE_DEVICE_CONFIGS` configures no devices rather than falling back to the configured radios.
- **Alerts survive a clock jump.** Silences and cooldowns are measured on a monotonic clock, so an NTP step after boot no longer fires a burst of false "node offline" alerts.
- **Lower-traffic reliability touches.** Request-path reads for the device-stats and topology views no longer hold the database writer lock; `/export` streams the window instead of loading it all into memory; the login limiter counts attempts atomically and bounds its table; the channel-directory fetch follows only http(s) redirects, has an overall deadline, and rejects markup in names; `/api/packet` with an out-of-range id returns 404 rather than 500; retention clamps an over-large age window; and the gunicorn entry point keeps live streams well below its thread count.

## 4.26.1 (2026-12-16)

### Fixed

- **The public channel is no longer listed twice.** A radio that is on the public channel is matched by the channel's fixed key, not by hashing the name "Public", so its traffic is now correctly recognised as the station's own and left out of the overheard list. Before, the overheard view relisted it as a channel the station was not on, so the same public messages appeared both as the station's own and as overheard.

## 4.26.0 (2026-12-16)

### Added

- **The public channel is read.** MeshCore ships a standing public channel whose key is a fixed, published value rather than one derived from a name, so the station could see its activity but not name or read it. That key is now built in: overheard public chat is recognised as "Public" and read like any hashtag channel, and the same twice-over check guards it (the MAC must match and the plaintext must carry a believable send time), so a stranger's packet on the same hash byte is never mislabelled. An operator can leave it out by excluding `Public`.

## 4.25.0 (2026-12-16)

### Added

- **Sub-hour channel directory refresh.** `[Channels] directory_refresh_minutes` sets how often the channel directory URL is re-fetched, for a faster feedback loop (minimum a minute); it takes precedence over `directory_refresh_hours`. The default stays 60 minutes.

## 4.24.1 (2026-12-16)

### Changed

- The channel directory example in `config.example.ini` uses a neutral placeholder URL.

## 4.24.0 (2026-12-16)

### Added

- **A channel directory URL.** `[Channels] directory_url` lets a station pull channel names from a URL you trust and try them against overheard traffic, in addition to the built-in list and the names learned from chat. The URL may return plain text (one `#name` per line) or JSON (names under `confirmed`, `candidates` or `names`, or a bare list); names are fetched in the background and refreshed every `directory_refresh_hours` (default 24). Excluded names stay excluded, and as ever a channel is only listed once its own traffic confirms the name, so the feed is treated purely as data.

## 4.23.0 (2026-12-16)

### Changed

- **One mark in the strip for the station's radios, with the list behind it.** The strip had a pill for every radio, and with several radios and feeders they ran off the page. It now carries one mark: the radio's name where there is one radio, otherwise how many are connected ("7 radios", "6 of 7 radios"), coloured by the worst of them. Clicking it lists every radio with its network, whether it is connected (a feeder: whether it is posting) and when it last heard a packet, and links to the radios on the Stats page (`#/stats?show=radios`).
- **In Live, a packet heard more than once shows the signal of its strongest copy.** The strength on a packet's own line was that of the copy heard first, which is often the weakest (the sender itself, before any repeater). It is now that of the strongest copy, by RSSI and then SNR, and its tip says so and which radio heard it ("Strongest of 7 copies, heard by ..."). Each copy under the row still has its own, and clicking the packet's line still opens the copy heard first.
- **When a radio last heard a packet.** `/stats/devices` gives `last_heard` and `seconds_since_heard` for every radio, from the packet log of the last day, and a feeder's card on the Stats page shows "Last heard" beside "Last post": posting is not hearing.

### Fixed

- **A feeder whose radio or receiver is not there no longer tells the station that all is well.** `meshconsole feeder` posted a heartbeat as soon as it started and every minute after, whatever the state of what it listened to. A receiver piped in with `--stdin` that could not start (its radio had hung), restarted with the feeder every minute by its service, therefore showed at the station as a feeder posting normally, with nothing heard. The feeder now posts heartbeats only while its source is there: with `--stdin`, from the program's first line of output (or once its output has stayed open 20 seconds) until it ends; with a radio of its own, while the radio's link is up. Frames already heard are still posted. A feeder with nothing to listen to shows as "not posting" after three minutes. Needs this version on the computer the feeder runs on.

## 4.22.1 (2026-12-15)

### Fixed

- **A packet's copies are listed in the order they were heard.** A radio on another computer (a feeder) stamps each frame with when it heard it and posts it a moment later, so its copy could come in after copies that were heard later. The lines under a packet in Live, and the list in its panel, were in the order the copies came in: a copy heard before the first one listed stood further down, and showed "+0ms" there. Copies are now in the order heard and their delays count from the earliest. The packet's own line is the copy heard first, also when that copy comes in after the row is on the screen: the row keeps its place, stays open if it was open, and takes that copy's time, signal and hops.

## 4.22.0 (2026-12-15)

### Added

- **Feeders: a MeshCore radio on another computer can be one of the station's radios.** The other computer runs `meshconsole feeder --url https://station.example --key-file feeder.key --usb /dev/ttyACM0` (or `--tcp`, `--ble`, or `--stdin` for frames from any other receiver as lines of JSON) and posts each frame its radio hears to the station; the station reads the frames with the same code as for a radio on a cable and shows the feeder under its own name in Live, Packets, Stats and the health report. Off by default: it needs `[Feeders] enabled = true` and a `[Feeder.<name>]` section holding that feeder's key (`meshconsole feeder-key` makes one). A feeder only listens: nothing can be sent through it and it is never offered as a radio to send from; on the other computer the radio's clock, contacts, channels and waiting messages are left alone. Posts go to `POST /api/feeder` with the key as a bearer token, are limited to what one radio could hear, and a caller that keeps presenting unknown keys is turned away for five minutes (a feeder with its key never is, whoever shares its address). A post whose answer was lost on the way back is sent again under the same name and filed once. The sending side never follows a redirect, so its key goes nowhere but the address it was given, and frames wait there for up to two minutes while the station cannot be reached. A feeder that stops posting shows as not connected without the station being reported as unwell. A station can have no radio of its own and take everything from feeders with `[Backend] mode = feeders`. In the dashboard a feeder has a card of its own on Stats (frames taken, refused, last post), reads "not posting" when it is silent where a radio on a cable would read as being retried, and is left out wherever a radio is chosen to send from. A feeder is taken to be where the station is: the maps end a route at the station whichever radio heard it. A message on one of the station's own channels that only a feeder heard is logged as a packet but does not join that channel in Chat, as for any radio here that is not on the channel.

## 4.21.4 (2026-12-15)

### Fixed

- **A packet that reached the station in one hop names its repeater too.** 4.21.2 and 4.21.3 gave the last repeater of a path the packet list's name for it where the path reading had none, but a path of one hop has no such name: the list weighs a hop by the hops beside it, and there are none. Its line in Live and its chip in the panel went on showing the bare ID ("from a0") among lines that named the same repeater. It now borrows the name the longer paths in the Live list give that ID as their last hop, when at least three do, all the same, none of them unsure; the tooltip says how many. Measured on two stations: 35 one-hop copies that name their repeater outright by a longer ID, each the repeater that would have been lent, none different. Nothing is lent to any other hop, and how a path is read is not changed.

## 4.21.3 (2026-12-14)

### Changed

- **A packet's panel names the last repeater on its path as the Live log does.** Under "Path to this station" the repeater this station heard the packet from showed as a bare ID ("a0") wherever the path reading could not confirm it, though the list named it, and since 4.21.2 so did the packet's lines in Live. Its chip now carries that name as a guess: dashed, in italics, with a question mark. The line above the map says so ("13 of 23 repeaters identified; the last is probably ..."), and the chip's panel gives the reason and offers the node. One rule serves both places. Only the last repeater is treated this way, the one hop the fallback was measured on; the others are still named only where a link confirms them, and the map still draws only confirmed repeaters.

## 4.21.2 (2026-12-14)

### Changed

- **A copy names the repeater it was heard from wherever the rest of the log already does.** The lines under a packet in Live take that name from the path reading, which gives one only where links seen on other paths confirm it; where it gave none the line showed the bare ID ("from a0"), though the packet's own row read the same hop as a named repeater. The line now falls back to that reading, in italics with a question mark as guessed names are marked elsewhere, and hovering says how many known nodes share the ID. Measured on two stations: the two readings never named different repeaters (373 paths), the fallback names the last hop of 67 of 220 paths on the station where the bare ID showed, and over 4,000 rows its names agree with the paths that name the same repeater outright by a longer ID. How a path is read is not changed.

### Fixed

- **The list of copies in a packet's panel ("Heard 4 times") is a table.** In 4.21.0 each line set its own columns, so a longer signal reading in one line moved that line's radio, hops and signal bars a few pixels away from the lines above and below. 4.21.1 gave the signal a fixed width; now the lines share their columns, each as wide as its widest entry, and the radio's name has the space left over instead of being cut short beside an empty column.

## 4.21.1 (2026-12-14)

### Changed

- **The copies of a packet give their delay to the millisecond.** Each line under a packet in Live, and in the packet's panel, said how long after the first copy it was heard in tenths of a second ("+0.6 s"). It is now in whole milliseconds ("+607ms"), set to the right under the time so the digits line up. Two radios that hear the same transmission are a few milliseconds apart, which a tenth of a second hid; the time is when the station logged the copy.

## 4.21.0 (2026-12-14)

### Live lists a packet once

- **A packet heard more than once is one line in Live.** The station stores a row each time a radio hears a packet, and Live showed every row: a packet two radios heard was two lines, and one that came in again from each repeater that passed it on was three or four. On a station with three radios, 1,000 lines were 316 packets. Now the line is the packet as it was first heard, and it stays where it is while more copies come in.
- **A count at the end of the line says how many times it was heard** ("4×") and opens the list: how long after the first each copy came, which radio heard it, the repeater it was heard from, its signal and its hops. A copy opens its own panel. On the keyboard, right arrow opens the list of the line in focus and left arrow closes it.
- **The packet's panel lists them too** ("Heard 4 times") and changes to the one chosen, so the path and signal of each can be looked at in turn.
- **What counts as the same packet.** On Meshtastic, the same sender and packet number. On MeshCore, the same kind of packet with the same payload: the path a packet has travelled is not part of its payload, so every copy matches. A channel message that one radio delivered read and another only overheard is one packet too. Copies come within seconds of each other (none more than 20 seconds after the first, in 10,000 rows from two stations); the same bytes heard more than 30 seconds after the first are a packet sent again, and get their own line.
- **The count above the list is in packets**, with the number of receptions behind them on hovering. "New packets" on the button that appears while the list is paused or scrolled counts packets too.
- **Nothing is hidden and nothing is stored differently.** Every reception is still in the database and in the list of its packet, and a filter by one radio still shows what that radio heard.

### Fixed

- **In a packet's panel, "Heard by" named the radio by its id** when the radio was not in the node list. It now gives the name the station uses for the radio, its `label` when it has one.

### Under the bonnet

- `/packets` gives every row a `packet_key` when something tells which packet it is (`same_packet.py`); rows of one packet have the same key. The key of a MeshCore channel message is made from its send time and text, the same way for a delivered message and for an overheard one the station could read.
- The list component (`vlist.js`) can now keep a row's element when its item is replaced (`update`) and lay rows out again when one changes height (`remeasure`). Live pages by rows as before, and goes on loading until the view is full, since a page of rows may be a handful of packets.

## 4.20.0 (2026-12-14)

### A radio can be given a label

- **A listed radio can have a `label`: what MeshConsole calls it on screen.** Until now a radio went by its own name and nothing else, so two radios with the same name read the same in every list, and a radio could not be called one thing on the station and another on the mesh. `label = Shack MeshCore` in a radio's `[Device.N]` section is used wherever the station names its radios: the radio lists in Tools (adverts, regions, channels), Stats, the health report, and the alert when a radio drops or comes back.
- **It does not rename the radio.** The name the radio has on the mesh is not touched, and the node keeps that name in the node list, on the map and against its messages. Without a label nothing changes.
- **`config.example.ini` said `device_id` was "a label shown in the UI".** It is the id a radio's packets are stored under, and was shown only when the radio had no name. The file now says so.

## 4.19.1 (2026-12-14)

### Fixed

- **The Stats page opens again.** Since 4.18.0 it showed "Stats could not start" and nothing else. When the Gone quiet list moved to the Nodes page, two functions that Stats still used were taken out with it: the one that draws the charts and the one that writes "Updated ... ago". Both are back as they were. No other page was affected, and nothing changes on the server.

### Under the bonnet

- `tests/test_frontend_calls.py` reads every module of the web UI and fails when one calls a function that it declares nowhere. That is what happened here, and nothing noticed: a module that calls a missing function still parses, and it fails only when that line runs. The check needs no browser and no Node.js.

## 4.19.0 (2026-12-14)

### A full MeshCore contact list can be kept clear

- **A station can now take the contacts that have gone out of its MeshCore radios' lists.** A companion radio keeps a list of the nodes it has heard announce themselves, 350 on most boards. Once the list is full the radio takes no more, and a node that is not on the list cannot be sent a message, nor a repeater be asked which regions it passes on. That is what stopped the Regions page on one station: its nearest repeater answered the call for repeaters and could not then be asked, because all 350 places were taken.
- **It is off unless you switch it on**, with `[Contacts] clear_stale = true`. `clear_stale = report` takes nothing out and says in the log what would go, which is the way to see what it would do to a radio first.
- **What goes.** A contact neither heard nor seen passing a packet on for 30 days: the period after which the site stops listing a node (`[Web] hide_nodes_after_days`), or `[Contacts] stale_days` when set. The station's own record of who was heard decides, together with the time the radio last changed the contact, whichever is later. So a repeater that never announces itself but passes packets on every day stays, and so does a node the radio heard while the station was not running.
- **Room.** When that leaves fewer than ten places free (`keep_free`), the contacts silent longest go as well until there are ten, but never one heard within the last day. `keep_free = 0` takes out stale contacts only.
- **What never goes.** A contact marked as a favourite on the radio; a node the station has exchanged direct messages with; and a contact that nothing dates (the radio gave no time for it that can be, and the station's record is too short to say).
- **When.** Two minutes after a radio connects and every six hours after that, one radio at a time, and not until the station has read its stored traffic for who was heard when. It is also done at once when a repeater has to be given a place for the regions question and the list is full. What was done is one line in the log for each radio, with the three contacts silent longest.
- **A node taken out comes back by itself** the next time the radio hears it announce itself, if the radio adds what it hears. Here it keeps its name and its place on the map; only the route the radio held for it goes.

### Fixed

- **A radio with room in its list could be told it had none.** The radio library keeps its own copy of the list, adds to it and never takes away, so a repeater lent to the radio for the regions question stayed in the copy after it had been taken back, and so did every contact the radio had written over. The copy is now put right from the radio whenever the list looks full, and when a lent repeater is taken back.

### Under the bonnet

- `meshconsole/contacts.py` holds the rule (`choose()`, which talks to no radio, and `told()` for the log line). `MeshCoreBackend.clear_contacts(rule)` reads the radio's list afresh, takes out what the rule names and returns what it did; three refusals running and the radio is left alone. The station builds the rule in `MeshtasticTool._contact_rule()` from the `node_hours` table (`DatabaseHandler.last_node_hours()`), the conversations it holds and the settings `contacts_clear`, `contacts_stale_days` and `contacts_keep_free`.

## 4.18.0 (2026-12-13)

### Gone quiet is on the Nodes page

- **The nodes that have gone quiet are now listed on the Nodes page, not at the foot of Stats.** They are nodes, and on Stats the list sat below the charts and the radios where it had to be scrolled to. A switch at the head of Nodes, "All nodes | Gone quiet", turns the page from one list to the other.
- **The switch says how many have gone quiet**, so the number is in view whenever Nodes is open, and it carries an amber mark when the list has something that wants looking at: many nodes that went quiet together, or a repeater that is still heard but has all but stopped passing packets on.
- **The page's choice of network applies to both lists**, and the count on the switch follows it. The list has its own address (`#/nodes?show=quiet`), and Back returns to the list you came from.
- What is listed, and the rules for it, are as in 4.16.0 and 4.17.0. Nothing changes on the server.

### Under the bonnet

- `static/js/views/stats/quiet.js` is now `static/js/views/nodes/quiet.js`, and its styles moved from `stats.css` to `nodes.css` (classes `nq-…`). The Stats page no longer asks for `/api/quiet`. The Nodes page asks for it apart from the node list, at most once in two minutes, and draws the list again only when the answer or the choice of network changes, since the node list itself changes with every packet.

## 4.17.0 (2026-12-13)

### Gone quiet: the repeater that is still there but has stopped passing packets on

- **The panel now names a repeater that is still heard while far fewer packets come through it than did.** The first version could not show this. A repeater that announces itself twice a day has been heard, so it is not quiet, even when it has all but stopped passing other nodes' packets on; only the nodes behind it were listed. That is what happened on one of the two stations this was measured on: 76 nodes went quiet within five hours of each other, and the repeater they had all come through was missing from the list because its own announcements still arrived.
- **It is listed above the table, under "Still heard, but passing far fewer packets on"**, with the hours of the last 24 in which it passed a packet on, what it did before, how many days it has been so, and when a packet of its own was last heard.
- **The rule.** A repeater has a normal of this kind when it was heard passing packets on in at least 18 hours of a day, on every day but one of the 30 before the fall began. It is listed when each day since has come to under a third of that, a packet of its own has been heard within the last day, and it is neither quiet nor just heard again. A fall that began longer ago than `[Web] hide_nodes_after_days` is what is normal for it now, and it is left out. Days are 24 hours of the station's listening, as elsewhere in the panel.

### Measured before it was built

On the same two stations' traffic as 4.16.0, hour by hour over seven weeks.

- **The rule as shipped lists a repeater three times on each station in seven weeks.** On one: the repeater whose fault is described above, from 18 hours after it began and still listed; one repeater for an hour; and one for 8 hours in its third week of passing nothing on. On the other: the station's own nearest repeater for 5 hours on the day it was being worked on, and another repeater twice (13 hours and 3).
- **Requiring a packet of the repeater's own within the day is what makes the rule usable.** Without it the same figures list 99 and 40 episodes: repeaters on their way to going quiet, which the panel shows soon enough as quiet, and every repeater behind a failed one.
- **Looser rules were tried and dropped.** "Heard in far fewer hours of a day than ever in the month before", for any node and counting its own packets too, lists little (none or one node on a typical day), but in most settings 70% to 95% of what it lists is back to normal a day later. For repeaters, lowering the floor from 18 hours to 12 roughly trebles the episodes, and forgiving seven bad days in place of one while asking only for a fall to under half lists some sixty on each station; neither finds another real fault.
- **What it costs in time.** A repeater heard in every hour is listed 17 hours after it stops, the time it takes its last 24 hours to fall under a third. The cluster of quiet nodes behind it shows after 12.

### Under the bonnet

- `meshconsole.quiet.passing_less(relayed, now, tick, most_days)` holds the rule; `survey()` returns the repeaters under `passing_less`, and `GET /api/quiet` passes them on with their names (`passed_hours`, `passed_before`, `days`, `last_own`, `last_passed`). Nothing new is stored: the hours a repeater was heard passing packets on are already in `node_hours`.

## 4.16.1 (2026-12-13)

### The first reading of stored traffic no longer slows the site

- **The site stays quick while the Gone quiet panel reads the station's stored traffic.** 4.16.0 reads it once, in the background, at the first start. On a station with 294,358 packets from 60 days that took 220 seconds, and for those 220 seconds the node list took 3 to 4.5 seconds to answer where it takes 0.3. The reading worked without a break, and a thread that does so makes every request beside it wait its turn at each read of the database. It now works in bursts of 25 packets and stops after each for as long as the burst took. In a test with a request as heavy as the node list, the request took 1.7 times as long beside the reading where it had taken 11 times. The reading itself takes about twice as long, and the panel says it is under way until it is done.
- **`GET /api/quiet` answers at once while that reading is under way.** It took 5 seconds on the same station, working through half a history from which nothing can be judged.

## 4.16.0 (2026-12-13)

### Gone quiet: the nodes that have fallen silent

- **Stats has a new panel, "Gone quiet": the nodes silent for longer than is normal for them.** Every node has its own normal. One repeater announces itself twice a day; another once in three days while routes run through it every hour; a handheld is heard when its owner is out with it. So a node is not listed for having been silent a day, but for having been silent much longer than it ever was in the month before.
- **A repeater that is passing packets on is not quiet.** Hearing a node means a packet of its own (an announcement, telemetry, a message) or a packet it passed on: a hop of a MeshCore path that names it outright, or that the path solver gives its name. A channel message under a name one node alone goes by counts too, as it does on the Nodes page. A repeater whose own announcement was last heard three weeks ago and which relayed a packet an hour ago is not on the list.
- **The rule.** A node's normal is the 30 days before it was last heard. It is listed when it has been silent for more than twice its longest silence in those days, and never sooner than 12 hours. A node heard on fewer than 7 of those days, or in fewer than 12 hours, has no pattern to depart from and is never listed.
- **A node that has gone is left out, as on the rest of the site**: silent for longer than `[Web] hide_nodes_after_days` (30 days unless the station says otherwise; a station that keeps every node uses 30 days here).
- **The nodes the station heard most come first**, ten of them, with the rest behind "Show all". Each row gives how long the node has been silent, its longest silence in the month before, how it was usually heard (how many hours of a day, and whether by its own packets or by passing others on) and when it was last heard. The page's choice of network applies.
- **Many going quiet together is said.** When eight or more of the quiet nodes, and at least a quarter of them, were last heard within the same six hours, the panel says how many and when. That usually has one cause: a repeater the station hears them through has stopped passing packets on, or the station's own radio is hearing less than it did.
- **Heard again.** A node heard in the last two days after such a silence is listed beneath, with how long it was away.
- **The station's own silences are not the nodes'.** Time is counted only while MeshConsole was running with a radio of that network connected. A station switched off for three days does not come back to find every node quiet. For the days before this version, when that was not noted, an hour counts if the network was heard in it at all, with gaps of up to 12 hours between such hours filled in. Where the station was not listening for part of a silence, the row says for how long.

### Measured before it was built

On two stations' own traffic, 80 days each, the last 50 scored with the month before each day to learn from.

- **What the panel would have shown.** On one station a median of 36 nodes a day (60 at most) out of some 660 with a pattern; on the other 63 (93 at most) out of some 480. Of the nodes listed on any one day, 8% and 7% were heard again within a day, 16% within three days and 31% within ten: what is listed mostly stays silent.
- **A fault it would have caught.** On the second station a repeater it depends on stopped passing traffic on at about 14:50 one afternoon, and nothing on the site said so. The panel would have listed 48 nodes that evening, as on the days before. At 03:00 the next morning, twelve hours on, it would have listed 72, with the note that 25 of them were all last heard in the same hour; by noon 84, and 37. At the top were repeaters heard in every hour of the day for a month with no silence longer than an hour or two. (As a station running this version records it, marking the hours it listened. Read back from traffic stored before then, where the station's listening has to be judged from what it heard, the same fault shows some hours later.)
- **Twice the longest silence, not one and a half times or three.** At one and a half times the panel is half as long again (medians of 52 and 72) and 11% and 9% of what it lists is back within a day. At three times it is shorter (22 and 51) and 5% is back within a day, but a busy repeater that falls silent is listed no sooner, since the 12 hours decide that, and a node with a night's silence in its normal waits a day and a half instead of a day.
- **What counts as passing a packet on was left where the path solver has it**, at 90% sure. Counting a hop from 50% sure names 84.9% of hops instead of 81.1%, and is right 98.9% of the time instead of 99.9% (96.0% instead of 99.3% when a third of the repeaters are hidden from it). The few more sightings were not worth names that are wrong ten times as often.
- **A clock that counted only the hours in which the station heard anything was tried and dropped.** It hid the fault above: after the repeater stopped, the station heard so little that its clock all but stopped too, and nothing was listed.

### Under the bonnet

- A new table, `node_hours`, keeps the hours each node was heard in and how (its own packet, named on a path outright, named by the solver), and the hours the station was listening to each network. At the first start the stored traffic of the station's period and the 30 days before it (60 days unless the period was changed) is read once in the background to fill it, after the solver has what it reads from history; the panel says so until that is done, and nothing is called quiet before. It is read again only if the period is made longer. Sightings no longer needed are dropped once a day.
- `GET /api/quiet` (`backend` optional) answers `quiet` and `back` (each with `id`, `name`, `network`, `last_heard`, `silent_hours`, `longest_hours`, `limit_hours`, `days_heard`, `hours_heard`, `hours_a_day`, `own_hours`, `relay_hours`), `judged` (how many nodes had a pattern), `together`, `days` and `reading`. Lengths of time are in hours the station was listening; `unheard_hours` is the time by the clock. The answer is worked out at most once in two minutes.
- `meshconsole.quiet` holds the rule (`normal_at`, `judge`, `survey`) and `Sightings`, which notes the hours as packets arrive and writes them a minute at a time. Its figures are constants at the top of the module.
- `PathSolver.passed_on(path, size)` gives the repeaters a travelled path shows passing a packet on, and whether the packet named each one itself.
- The Stats page asks for the panel apart from its other figures, so working out every node's normal never holds the page up.

## 4.15.1 (2026-12-13)

### Regions: asking now works on the radios stations have

- **A repeater the radio does not hold as a contact can now be asked.** MeshCore companion firmware 1.14 and older sends such a request only to a node among the radio's contacts, and refused it: the round found the repeater and then said "the radio would not send the request". The repeater is now lent to the radio as a contact for as long as it is being asked, and taken out again afterwards, so the radio's contacts are left as they were. Newer firmware is asked straight away, as before.
- **The station listens for 20 seconds after its call, not 8.** A repeater waits a random time before it answers. Answers to other people's calls were heard up to 7.6 seconds after the call, so an answer could arrive after the station had stopped listening.
- **A call nobody answered is made again half an hour later, up to three times**, before the station goes back to asking once a day. A round that failed for a reason is not tried again early: the reason will not have changed.
- **A radio that is not transmitting says so.** A MeshCore radio that has sent nothing for about 25 days can stop transmitting until it is restarted (a fault in the firmware's send timer, seen on 1.14.1). Such a radio took the call, never sent it, and the page read "No repeater answered the call". The station now reads from the radio how many packets it has sent and how many are waiting, says "The radio took the call but did not transmit it", and does not hand the radio another call while earlier ones are still waiting.
- **The Regions page says why a radio's last round failed**, in place of the line about nobody answering. The reason was shown only until the station was next restarted.

### Under the bonnet

- A radio whose contact list is full is not lent a contact (it could make room by dropping its oldest); the page says the list is full.
- What the radio answered when it refused a call or a request is written to the log, and so, at each connect, are its firmware version, model and room for contacts.
- `REGION_LISTEN` is 20 seconds; `REGION_RETRY_MINUTES` and `REGION_RETRIES` in `core.py` set the early tries.
- A station that asks once a day also transmits once a day, which keeps its radio from reaching the 25 days.

## 4.15.0 (2026-12-12)

### Nodes that have gone are left out of the site

- **The site shows the nodes heard, or seen relaying, in the last 30 days.** A station that has run for a year knows thousands of nodes that have gone: one knew 7,870, of which 1,186 were still about. The Nodes page, the Topology map and graph, search, the node pickers, the counts on Stats and the names given to the hops of a route now all leave the others out. The Nodes page says so beside its count, and a search that only silent nodes fit says that they are known and why they are not listed.
- **Nothing is deleted.** Every packet stays in the database. A node is back within a minute or so of being heard. One that is left out keeps its name wherever it appears, still opens from a packet or a message of its own, and still counts when the sender of a channel message is matched to a node.
- **`hide_nodes_after_days` under `[Web]` sets the period.** `0` keeps every node the station has ever heard, as before.
- **A repeater that is passing packets on has been heard.** Many repeaters' own announcements reach a station rarely or never, while routes run through them all day. A repeater named on a path by three bytes, or by two bytes on two different days, now counts as seen then, and its "last heard" says so. On the station above that was some 400 of the 1,186. Two bytes on one day are not enough to go by: a repeater the station has never heard announce itself shares its two bytes with some known node one time in ten, and four in five of those chance matches are seen on one day only.
- **"Last heard" counts every packet for as long as a node is listed.** It counted a node's announcements, and its other packets for the last day only. A node that sent telemetry or a message a fortnight ago and last announced itself six weeks ago read as heard six weeks ago, and would have been left out. On the same station that was 34 nodes.
- **A hop is named only from the nodes still about.** A hop given by one byte was shared by 20 to 35 known nodes, most of them long gone, and is now shared by about three. Measured on that station's own traffic, from paths that name their hops in full cut down to one byte: the names Live gives its hops, which the Topology graph also uses, were right 55 times in 100 where it was sure of them and are now right 74 times in 100. Route trails, Backbone and Cinema were right 99.8 times in 100 and still are, and name as many hops (88.6 in 100 against 88.7). Leaving out every repeater whose own announcement had not been heard would have named 78 hops in 100 where 91 were named, which is why relaying counts.
- **The Topology graph draws the links seen within the period**, between the nodes still about: it had 8,120 nodes to place on that station and has 1,449.
- **On the map, the "Heard any time" choice is now "Last 30 days"**, and a link is drawn between two nodes that are both drawn.
- **Stats counts the same nodes.** "Active nodes" added how many senders the station had ever logged, which counted the names on channel messages as well as nodes. It now gives the nodes still about, the figure the Nodes page gives, and so do the rows for the two networks.

### Not changed

- A hop that a packet names outright, by two or three bytes that one node alone has, keeps its name however long ago that node was heard.
- The sender of a channel message is matched against every node the station knows, as before. Somebody who chats every day may not have announced their radio for months, so a name two nodes share stays undecided.
- A film in Cinema shows who was sending in the hour it covers. Its hops are named from the nodes still about today, so in a film or a packet older than the period a one-byte hop through a repeater that has since gone is left without a name.

### Under the bonnet

- `GET /nodes` gains `hide_after_days`, and still returns every node: the page leaves the others out of its lists.
- A new table, `relay_seen`, keeps when each repeater was last seen passing a packet on. At the first start the stored traffic of the last 90 days (or of the period, if that is longer) is read once in the background to fill it. Until that has finished, hops are named from every node as before.
- `python -m meshconsole.path_benchmark` now scores a station's traffic both ways, with every node offered and with only the nodes still about (`--days`, 30 unless given), so the effect of the period can be measured on any station before or after changing it.
- `PathSolver` takes `keep_days` and answers `is_current(key)` and `relayed()`; `RouteDecoder` takes `current`; the graph is built from `load_adjacency_since`.
- `PathSolver.refresh()` waits for a reading of the nodes that is under way. Asked for during one, it was lost, and a node stored in that moment stayed unknown to the solver for five minutes.
- The page's own list of nodes gains `listed`, `isListed(lastSeen)` and `hideAfterDays`; `search` looks through the listed nodes only.

## 4.14.0 (2026-12-11)

### Regions: found without being asked, and shown with what was heard in them

- **A station now asks nearby repeaters for their regions by itself, once a day.** In 4.13.0 this happened only when the signed-in operator pressed the button. This is a change to what a station transmits: two minutes after a MeshCore radio connects, and then every 24 hours, it makes one short call that no repeater passes on and sends one request to each of up to eight repeaters that answer. Nothing on the radio is set or changed, and it goes on receiving while it asks. `ask_every_hours` under `[Regions]` changes how often; `0` leaves asking to the operator.
- **The Regions page lists the regions busiest first**, by the packets sent to each that were heard in the last seven days (it was a day), with when each was last heard.
- **Each region lists the channels heard in it**, with how many messages, each a way into that channel's chat. Packets the station cannot read (another kind of packet, or a channel it has no key for) are counted beside them.
- **Sent to a region** lists the messages themselves, newest first, up to 200: who said it (a node you can click), the region, the channel, and the hops, which open the way the message took. Where more than one region was heard, the list can be narrowed to one.
- **Traffic sent to a region the station cannot name is listed too**, as "not named", with its channels and messages. It takes the region's name as soon as the name is learned.
- In Chat, the region beside a message's hop count leads to the page.

### Fixed

- **Traceroute's form.** In 4.13.0 the Regions page's styles also applied to the row holding the Traceroute form's destination and hop fields, changing its layout. The Regions page now has style names of its own.

### Under the bonnet

- Packets sent to a region are noted as they are stored (table `scoped_packets`), so a week of them is read back without going through all other traffic. Packets already stored are gone through once, in the background at start-up, for the last seven days.
- `GET /api/regions`: each region gains `last_heard`, `unread` and `channels`; `unnamed` holds the same for regions without a known name; `messages` is the newest channel messages sent to a region; `heard.hours` is now 168; regions come busiest first.

## 4.13.0 (2026-12-11)

### MeshCore regions

- **Tools has a Regions page.** A MeshCore sender can keep a message inside a region, and a repeater passes it on only when that region is set on it. *Ask nearby repeaters* has the station's own radio find the repeaters it can reach directly and ask each which regions it passes on. The page lists every repeater that answered the call, how well it was heard, its regions, and whether it passes on messages sent to no region; and every region known, with how many repeaters in reach pass it on and how many packets sent to it were heard in the last day.
- **How it asks.** One short call that no repeater passes on, to which repeaters in earshot answer with their key; then one request to each of the eight heard best, one at a time, each answered straight back. A repeater answers only a request that reached it directly, so repeaters further away cannot be asked this way. A round takes from about ten seconds to two minutes.
- **A message sent to a region says so.** In Chat the line under a message names the region ("ex") beside the hop count, and a packet's panel has a Region row. This covers channels the radios are on and channels they only listen to. A packet carries a code made from the region's name and not the name, so a region is named once its name is known: from a repeater's answer, or from `names` under `[Regions]`. Otherwise the message is marked as scoped, with no name.
- **Nothing needs switching on to hear a region.** A companion radio hears a message sent to any region as soon as one reaches it. Whether one reaches it depends on the repeaters between: the page shows which of the ones in reach would pass it on.
- **Asking is the signed-in operator's**, and counts against the same airtime limit as other transmissions. The page itself can be read by anyone who can read the dashboard.
- **The station can ask by itself**: `ask_every_hours` under `[Regions]`. It is off unless set, so a station transmits nothing it was not asked to. When set, a radio asks once it has been connected for two minutes and then at that interval, never more than hourly.
- What a repeater said is kept, with when it last answered. One that stops answering keeps its regions, marked as not having answered the last time; one not found for 30 days is forgotten.

### Under the bonnet

- `meshconsole.regions` holds the region code (`region_key`, `transport_code`) and the book of known names (`RegionBook`).
- A message delivered on one of the radio's own channels now keeps the region code of the frame that carried it (`scope` in the stored packet). Messages stored before this version do not have it.
- `GET /api/regions` returns the regions, the repeaters and their answers, the last round per radio and the round in progress. `POST /meshcore/discover-regions` starts a round (`device_id` to ask from one radio).
- `/packets` and `/channel-messages/<name>` gain `scoped` and `region` on packets and messages sent to a region.

## 4.12.2 (2026-12-11)

### Fixed

- **Clicking a sender in Chat opens that sender's node** where one known node goes by the name, as it was meant to. A page just opened draws its messages before the list of nodes has arrived, and a click then opened a panel headed "Known by name only", which said the sender had never announced itself, above a link to its node. The name is now looked up at the click, not when the message is drawn.
- That panel, where it is still reached, no longer says a sender was never heard announcing itself when a node does go by the name.

## 4.12.1 (2026-12-11)

### Fixed

- **Somebody who is chatting no longer reads as offline.** A MeshCore channel message names its sender and carries no key, so a node's "last heard" moved only when the radio itself was heard, and most people's radios announce themselves rarely. A node could say "last heard three months ago, offline" above a list of what it said this afternoon. Over a day on two stations, 44 of 52 and 24 of 30 people who spoke on a channel, and whose name belongs to one known node, were shown as offline; 29 and 11 of them as unheard for over a month.
- **Where one node alone goes by a name, a channel message under that name now counts as the node being heard**: in the Nodes list and everything drawn from it, and in the node's panel (its state, last heard and packets in 24 hours). The panel says so in a line, with when the node's own key was last heard. Messages on channels the radios only listen to count as well.
- Where several nodes share a name nothing says which of them spoke, and none is marked; the panel already says so.
- The name is the only thing a channel message gives, so the link was checked against something else: the repeater a message first passes, and the repeater the node's own adverts first pass. They are the same for 58% and 62% of such names (about 80% of those whose node has ten or more adverts to compare), where 1% would be chance.
- `/api/node` gains `said_last` and `said_24h`; its `last_seen` and `packets_24h` remain what the node's own key was heard sending.

## 4.12.0 (2026-12-11)

### Cinema and live trails: drawn where the packet went

- **Trails no longer run off to far-away dots.** A film used to place every hop on some repeater, by the older matcher's best guess. Measured over a day on two stations, 45% and 49% of the one-byte hops it placed were put on nodes that had not been heard for more than three months. Among them were some forty nodes heard once each on two days in May, with positions scattered over open sea north of Scotland. 19% and 8% of the legs it drew were longer than 150 km, where about 2 real legs in 100 are on one station and 3 in 1,000 on the other, and the longest were 1,272 km and 8,609 km.
- **A hop is now placed only where the links seen on fully named paths say which repeater it was.** This is the rule that names the hops in a packet's panel since 4.11.0, right 99 times in 100 on held-back paths. An unnamed hop is not drawn; the trail goes on through the hops that are known. On the same day's traffic every packet with a path still draws a trail on one station and 99 in 100 on the other, with about half the hops placed.
- **A position is used only where radio could have carried the packet.** Two points on a trail may be 400 km apart if one hop separates them, and 100 km more for each further hop. Between repeaters named by three-byte hashes, which leave no room for a chance match, at most 3 pairs in 10,000 are further apart than that at any number of hops; a long path wanders, and sixteen hops apart the median is still about 250 km. A repeater that is known to relay but says it is in West Africa, or a sender that says it is in the Arctic, keeps its name and is not drawn there.
- With both, legs longer than 150 km fall from 19 in 100 to 4 on the first station (a leg now often spans hops that are not placed) and from 8 in 100 to 3 in 1,000 on the second. The longest leg falls from 1,272 km to 569 km and from 8,609 km to 352 km. On held-back paths the reach test removed 45 of 26,668 correctly named hops on one station and 5 of 31,456 on the other, and nothing else, so it costs almost nothing where positions are honest.
- The trail the Map draws as a packet arrives follows the same two rules.
- A position that is not on the Earth, or is the 0, 0 that stands for none, is never used: in a film's node list, on a trail, on the backbone or in a packet's path.

### Cinema captions

- **A channel message the station cannot read is captioned as that**, with a lock and the channel's ID: "Encrypted message · channel 74". It used to read "mc:mesh message", which is how the packet is filed, not something to show.
- **One the station can read is captioned with who said it and where**, like any other channel message, including messages on channels the radios only listen to. These were "mc:mesh message" too.
- The sender's name is shown once, not again at the start of the text, and the same words are captioned once when a message is in the window twice (as the radio overheard it and as it was delivered, or heard again by another path).

### Under the bonnet

- The answer for a path is remembered for a day (`PathSolver.named_keys`), because the same path is asked about as it arrives, as it is drawn, and each time a film of that hour is played. A day's film is worked out once; without this it took about ten seconds on either station.
- `meshconsole.placement` holds the two tests (`usable`, `within_reach`) and the figures they rest on.

## 4.11.1 (2026-12-11)

### Backbone map

- The map opens on the busy part of the backbone. One far-off trunk used to set the view so wide that no repeater was named.
- Repeater names are placed so that they do not cover each other, and more of them appear as you zoom in.
- A trunk longer than 150 km is drawn dotted, without the drifting dots, and its panel says what else it may be: a link carried over the internet, a repeater that gives the wrong position, or two repeaters whose keys begin alike. Its count is still what was heard.

### Fixed

- **Stopping in the first minute or two after starting could crash on the way out.** 4.11.0 reads stored traffic in the background at start-up, and a shutdown during that reading closed the database connection it was using. Nothing stored was harmed, but the process could end with a crash instead of cleanly. Shutdown now stops that reading and waits for it, and a connection in use is never closed from under its reader.
- The steps between repeaters that the first start reads from stored traffic are written only once all of it has been read. Cut short, by a shutdown or a power cut, the reading is done again at the next start instead of being taken as finished.

## 4.11.0 (2026-12-11)

### The backbone

- **Topology has a fourth mode, Backbone.** It draws only the busiest trunks between MeshCore repeaters, each as thick as the traffic it carried in the last hour, six hours or day, with dots drifting along it the way most of that traffic went. A packet that arrives crosses the map as a pulse, trunk by trunk, in the order it travelled. The panel beside the map ranks the trunks, each with its count and trend, ticks them up as packets arrive, and shows how many hand-offs between repeaters were heard in the last minute. Click a repeater to open it. Click a trunk, on the map or in the list, for its figures and for both of its ends.
- **Every figure is counted, none estimated.** A packet counts on a trunk only when the repeaters at both ends are known, and once however many copies of it were heard by different routes. A trunk's figure is therefore a floor. Counts are kept for a day and read back from stored packets after a restart.
- **`[Station] latitude` and `longitude`** give the station a position when its MeshCore radio has none: for its pin on the maps, the end of a message's route, and the trunks that end at it.

### Naming repeaters: measured again, and made more careful

- **A correction.** 4.9.0 said that a hop named from learned links was right 99 times in 100. That figure came from a small early test and was too high. Measured properly, on the newest 4,000 fully named paths of each of two stations, cut down to one byte a hop, with the matcher taught only by older paths, it was right 90 times in 100 on one station and 95 on the other. With a fifth to a third of the repeaters hidden from what it learned, as old firmware hides them, it fell as low as 77.
- **Why, and what changed.** A link seen once counted the same as a link seen a thousand times, so the more links were learned, the less they told two repeaters with the same byte apart. Steps between repeaters are now counted, with their direction, and a hop is named only when those counts make one repeater at least nine times in ten likely: against every other repeater with that byte, and against one that has never been seen on a named path at all. Otherwise the hop is left unnamed, as before.
- **The result, on the same test:** it names as many hops as before (68% and 71% on the two stations, from 69% and 73%) and is right 99.6% and 99.1% of the time. With repeaters hidden it is right 98.4% to 99.5% of the time, and gives a hidden repeater somebody else's name about once in a hundred, down from once in ten to twenty.
- For comparison, the older matching that Live's hop chips, the Topology graph and Cinema still use gives every hop a name and was right for 54% and 31% of them on those paths. Those views are unchanged in this release.
- `python -m meshconsole.path_benchmark --db <database>` runs the measurement on your own station's traffic, read-only, so any later change to the matching can be checked against it.
- The first start after upgrading counts the steps again from stored traffic, in the background; route names fill in over the first minute or two. Packets routed directly are no longer learned from: their path lists the hops still ahead of them, not the ones behind.

### Smaller things

- A channel's people list has a box to find someone, once it is longer than eight.
- A MeshCore node's panel lists the channel messages sent under its name, on your own channels and on ones your radios only listen to. Where several known nodes share the name, it says so.
- Live's "Text messages" filter takes in channel messages read off the air as well as stored ones.

## 4.10.0 (2026-12-10)

### Channel names learned from chat are kept

- Since 4.6 a channel named in channel chat ("we're on `#our-net`") has been recognised from then on. But a name read on a channel the radios only listen to was held in memory: once the message that named it was a couple of days old, the next restart forgot it, and the channel went back to being unnamed activity. Learned names are now stored, the 400 most recently mentioned, and come back on start.
- Names are picked up as chat arrives, not only when somebody has Chat open.
- Nothing else changes. A name alone shows nothing until the channel itself is heard, direct messages are never read for names, `[Channels] exclude` keeps a name out, and `[Channels] learn = false` turns all of it off, stored names included.

## 4.9.2 (2026-12-10)

### Fixed

- **Channel messages with a hop count but no route.** The MeshCore library can match a delivered channel message to the frame that carried it, which is where the message's path comes from. Releases up to 2.3.0 did this unasked; later ones wait to be told, so a station on a newer library recorded how many hops each message took and nothing else. MeshConsole now asks for the matching when it connects. The fallback added in 4.9.1 stays for a library that cannot do it, and no longer guesses after the library has looked and found nothing.
- A message whose path was never recorded now says so when opened ("Passed on 12 times on the way here. The radio did not report which repeaters those were.") instead of showing no path section at all. A message heard directly says that too.

## 4.9.1 (2026-12-10)

### Fixed

- Some MeshCore radios deliver a channel message with the number of hops it took but not the path, so those messages opened with a hop count and no route. MeshConsole now takes the path from the frame that carried the message, when that frame agrees with the message on what it was: a group text, the same number of hops, named by the same number of bytes. Messages received before this release keep their hop count only.

## 4.9.0 (2026-12-10)

### How a message got here

- **A message's hop count opens its route.** In Chat, each received channel message shows how many hops it took. Click it for the message's packet, with the repeaters it passed through in order and the route drawn on a map as far as your station.
- **Only repeaters that can be named are named.** A MeshCore path names each repeater by the start of its key: one byte on older firmware, which dozens of known nodes share, or two or three on newer firmware, which usually names one. MeshConsole now learns which repeaters hear each other from the paths that name their hops in full, and names a one-byte hop only where such a link joins it to the hop beside it. Measured against paths whose repeaters are known, hops named this way were right 99 times in 100 (too high: see the correction under 4.11.0); picking the nearest node that shares the byte was right about one time in three. A hop with no link to go by is shown as its ID and left off the map, and the line is dashed where it bridges one.
- **It gets better as it listens.** The links are kept between restarts, and the first start after upgrading reads them from the traffic already stored. Every path in the packet list opens the same panel.

### Who is on a channel

- Each channel in Chat has a people button with a count. It lists everyone heard on the channel in the last seven days, most recent first, with how much they said and when they were last heard. Each name opens that node, as a sender's name in the thread does.

### Fixed

- A message delivered by the companion radio with two- or three-byte path hashes was read one byte at a time, so it showed twice or three times as many hops as it took, under the wrong repeater names. About one message in ten was affected, and the same misreading fed the path learning.

## 4.8.0 (2026-12-09)

### Whoever sent a channel message can be clicked

A MeshCore channel message says who sent it in its text only, so a sender was a node to click only when exactly one node the station knew went by that name. Most people chatting never announce themselves widely enough to be known that way, which left most names in a thread as plain text.

- **Every sender in Chat opens a panel.** A name that belongs to one known node opens that node, as before. Any other name opens the same panel with what has been heard under it: when it was first and last heard, how many messages in the last day, and its recent messages with the channel each was on.
- **Names that might be a known node say so.** When several known nodes go by the name, the panel lists them. When none does but a known node's name differs only in spacing, symbols or emoji, that node is offered as a similar name. Neither is picked for you.
- **The same in the packet list.** A channel message in Live shows its sender in the From column, clickable in the same way, whether the station is on the channel or only hears it.

### Fixed

- Opening a channel message from the packet list could show "(no text)" although the row itself showed the message. The panel now shows the same words as the row. A message that cannot be read says why instead.

## 4.7.0 (2026-12-09)

### Every channel reads the same

A channel your radios hear but are not on used to look like a lesser thing: listed after your own, with dashed bubbles, no sender names and nothing to click. It is the same chat, so it is now shown the same way.

- **Senders are named, and are nodes you can click.** A message on a listened-to channel shows who sent it above the bubble, as on your own channels, and the name opens that node whenever it is one the station knows.
- **One list.** Your own channels and the ones you only listen to sit together, most recently active first, with the same rows: the last speaker and what they said, the time, and an unread count.
- **Same thread.** Ordinary bubbles, messages grouped by sender, and the channel details button works. Details show the channel's ID, and for a listened-to channel the radios that hear it.
- **Signed out, there is nothing to tell them apart.** Every channel offers the same "Sign in as the operator to send". Signed in, a listened-to channel carries a faint mark in the list and a one-line note where the message box would be, because sending needs a radio on the channel.
- **New messages arrive promptly.** A thread on a listened-to channel now refreshes as its messages are heard, instead of waiting for the next slow tick.

### Fixed

- With more than one MeshCore radio, a channel that one radio was on could be listed a second time because another radio heard it. Channels are now told apart by their key, so each appears once.
- A message on a listened-to channel that was heard more than once (by a second radio, or again as a repeater passed it on) was shown and counted once per hearing. It is now one message, at the time it was first heard.
- Renaming a MeshCore channel from MeshConsole left the old key in memory until the next restart, so traffic went on being sorted by the name the channel used to have.

## 4.6.1 (2026-12-09)

### Station notes are for the operator

- In Chat, a channel the station only listens to no longer tells every visitor that the station is not a member and how to add it to a radio. That note is now shown to the signed-in operator only; a visitor sees the messages and nothing underneath.
- The channel details window likewise keeps its notes about how the radios are set up for the operator.

## 4.6.0 (2026-12-08)

### Channel names are learned from the air

People announce channels in chat — "we're on `#our-net` tonight" — and that is how anyone finds one. MeshConsole now does the same: a channel named in channel chat is recognised from then on, and read when a radio hears it.

- Names are taken from chat on the channels your radios are on, and from the public channels they overhear. Direct messages are never read for names.
- **Only real traffic is shown.** A name being mentioned lists nothing. A channel appears once a message is actually heard on it, and drops off again after 48 hours of silence like any other.
- A learned name is checked exactly as a built-in one is: the packet has to confirm it, twice over.
- Names come from the last 30 days of chat and are worked out afresh after a restart; nothing new is stored. At most 400 are kept, the longest unmentioned making way.
- `[Channels] exclude` keeps a name out however it was learned, and `[Channels] learn = false` turns learning off.

### The built-in list is plain subjects and places

- The built-in names are now general knowledge only: everyday subjects, and places on the map — the nations, regions and counties, every UK city, the larger towns, the South West in more detail, and the nearest neighbouring countries.
- The names of particular groups, clubs and nets are no longer built in, and the few that 4.5.0 carried have been removed. Those are exactly the names that get mentioned on air, so they are learned instead.

## 4.5.0 (2026-12-08)

### Many more public channels are recognised

The built-in list of public MeshCore channels has grown from a few dozen names around the South West to several hundred, and it is now put together the way channels are actually named.

- **Subjects in everyday use**: `#weather`, `#news`, `#ping`, `#bot`, `#wardriving`, `#hamradio`, `#pmr446`, `#sota`, `#local`, `#repeaters` and more, beside `#public`, `#chat`, `#test` and `#emergency`.
- **Places across the UK and Ireland**: the nations, regions, every county, the islands and uplands, and a couple of hundred cities and towns — with the South West still covered in most detail — plus a few of the largest communities abroad.
- **Spellings are worked out, not listed.** Channel names are mostly lowercase with the words run together or hyphenated, so a place of several words is matched as `#isleofwight`, `#IsleOfWight`, `#IsleofWight` and `#isle-of-wight`. A region or county is also matched with the usual side-channel endings: `#devon-chat`, `#essexmesh`.
- The list is public names only — subjects and places on the map. Channels named after a person or a callsign are not in it, nor are channels about someone's identity, health, faith or politics. Add any channel of your own with `[Channels] recognise`.

### A name has to be confirmed twice

A longer list needs a stricter test, because a channel packet's own check is only two bytes and a stranger's packet will now and then pass it by chance.

- A packet is given a channel name only if its check matches **and** what it decrypts to carries a believable send time. A chat packet must also read as a chat message: valid text of the plain message type.
- A channel appears in the Chat list by name once a message has been read on it. Data packets alone no longer put a name in the list; they stay counted as nearby activity.
- Messages in any script, and emoji, are recognised as text. Previously a message that was mostly non-Latin characters or emoji could be taken for data and left out.
- Checking a packet against the list is about ten times faster than before, so the longer list costs nothing noticeable.

### Other changes

- `[Channels] exclude` now leaves a channel out under every capitalisation, matching the way names are recognised. Listing `#emergency` once covers `#Emergency` and `#EMERGENCY` too.
- Chat: the "overheard" label is gone from the channel list and the conversation header. A channel a radio hears but is not on looks like any other channel — its `#` name and network badge — and still opens read-only, with a note under the conversation saying this station is not a member.

## 4.4.1 (2026-12-08)

- Channel-name case matching now also covers the first letter of each word in a multi-word name, so a channel written as several words — separated by spaces, hyphens or underscores — is recognised title-cased too (`#west country` also matches `#West Country`). A single glued word with no separators has no word boundaries to find.

## 4.4.0 (2026-12-08)

- **Overheard channels now show which network and keep their `#`.** A discovered channel carries its MeshCore (MC) badge like every other channel, and its name is shown in full, including the leading `#`. This keeps a hashtag channel a radio overhears (say `#public`) clearly distinct from a member channel of a similar name (say the standard `Public`), which previously looked like a duplicate.
- **Channels are recognised whatever case they run in.** Because a channel's key is derived from its exact name, `#Devon`, `#devon` and `#DEVON` are different channels; each recognised name (built-in or from `[Channels] recognise`) is now matched under its common capitalisations, so you no longer have to list every spelling. A casing nobody is using never matches (the packet's own MAC has to confirm it), so this only broadens what is recognised — it never mis-reads a channel.

## 4.3.1 (2026-12-08)

- Overheard channels are listed only while they are active. A channel a radio overhears — named or not — now drops off the Chat list once it has been silent for 48 hours, the same window the app already uses for channel activity, so the list stays current instead of accumulating long-quiet channels. Open a channel and its thread can still look further back (7 or 30 days).

## 4.3.0 (2026-12-08)

### Overheard channels live in the one Chat list

The separate "Overheard nearby" panel is gone. The public channels your radios can hear but are not members of now sit in the **Channels** list alongside the ones you are on, each marked **overheard**. Open one and it reads like any other conversation — its decoded messages in the main pane, oldest to newest, searchable, with history ranges — but read-only, since this station is not a member. A footer still counts the channels active nearby whose names are not known.

- Recognised channels are decoded on demand for the thread view, read-only, using only the channel's public name as the key. Nothing is transmitted.
- Emergency and safety channels are back in the built-in recognised list. They are only ever read if a radio actually overhears one — never fabricated — which can be useful situational awareness. An operator who would rather not see them still lists them under `[Channels] exclude`.

### API

- `GET /channel-messages/<name>` now returns decoded overheard chat (each message flagged `overheard`) for a recognised channel this station is not on, when it has no stored member messages. Honours `hours`, `search` and `limit`.

## 4.2.2 (2026-12-08)

- Overheard channels: emergency and safety channels are no longer in the built-in recognised list, so their traffic is never decoded and shown by default. A new `[Channels] exclude` setting drops any channel from being surfaced, whether it is in the built-in list or one you added.

## 4.2.1 (2026-12-08)

- Chat: clearer wording in the "Overheard nearby" panel when no channel has been recognised yet.

## 4.2.0 (2026-12-08)

### Overheard channels: read the group chat your radios hear

A MeshCore radio overhears group messages on channels it is not a member of. These used to be dropped; MeshConsole now keeps them and, for a public **hashtag channel**, reads them. The channel's public name *is* its key, so recognising a channel is the same thing a radio does when it joins one — no secret is broken.

- **Live** shows overheard group chat with its channel, and the message itself when the channel is recognised. A channel it cannot name is shown as activity ("a channel this station is not on").
- **Chat** gains an **Overheard nearby** panel: the public channels your radios can hear but are not on, read-only, with their recent messages and a count of other channels active nearby whose names are not known.
- A curated list of well-known public channels (UK, weighted to the South West) is recognised out of the box. Add your own with `[Channels] recognise = #Devon, #Cornwall, ...`, exactly as written including the `#`.
- Recognising and reading a channel is **read-only and never transmits**. Channels secured with a private random key (not a public name) are shown only as activity — their messages cannot be read, and MeshConsole does not try. Chat before the upgrade was not stored and cannot be recovered.

### API

- `GET /overheard-channels` lists recognised channels (name, hash, counts, recent decoded messages, whether it is on one of your radios) and anonymous channel activity by hash.
- MeshCore group packets in `/packets` now carry `channel_name` when recognised and `channel_text` for readable overheard chat.

## 4.1.1 (2026-12-08)

- **Maps load again.** OpenStreetMap now refuses map tiles to a browser that sends no Referer, and answers each request with a "403 Access blocked" picture. MeshConsole's pages tell browsers to send other sites nothing, so every map (Topology, Cinema, node and packet details, the inline maps in Live) showed that picture in place of the map. Tile requests now carry the dashboard's address (scheme and host only, never the page), as OpenStreetMap's [tile usage policy](https://operations.osmfoundation.org/policies/tiles/) asks. Everything else is unchanged: the pages are still served with `Referrer-Policy: same-origin`.
- Tiles come from `tile.openstreetmap.org`, the one address the policy names, not the older `a`, `b` and `c` hosts, which may be withdrawn. If a reverse proxy in front of MeshConsole sets its own `Content-Security-Policy`, allow `https://tile.openstreetmap.org` in `img-src`.
- The test suite now checks that every script of the interface parses, and runs the code that makes the map layer.

## 4.1.0 (2026-12-08)

### Overheard MeshCore traffic shows who it is really from

A MeshCore radio hears requests, replies and path packets on their way between other nodes. These were listed as sent by the listening station itself; on a busy mesh that was more than half of the Live log.

- An **info request** (a login or status request, `ANON_REQ`) carries its caller's public key, so Live now shows the caller and the node it was sent to. A caller that has never announced a name is shown by its key.
- **Requests, responses and path packets** name each end by a single byte. Live shows the most likely node for each end, in italics with a `?`, and only when the match is likely enough to be worth naming. The packet details say how sure the match is and how many known nodes share that ID.
- Rows are labelled **Request**, **Response** and **Info request** instead of all being "Routing", and the summary names the repeater that relayed the packet first.
- The packet details gain a "Heard by" line for the station that received the packet.
- This applies to packets already in the database. New packets are also stored under their caller, or under no node at all when the packet names nobody, so node filters, exports, the "busiest node" figure and the live map trails no longer credit the listening station.

### Live filters

- **Positions covers both networks.** The filter used to list Meshtastic position packets only. MeshCore nodes give their position in their adverts, so adverts that carry coordinates are now included, with a summary such as "Repeater at 50.35481, -4.78091".
- **New filter: "All but requests & routing"** hides the relayed chatter and leaves messages, positions, adverts and telemetry.
- The Telemetry filter includes MeshCore telemetry.
- **Type filters are fast on large databases.** On a log of 1.5 million packets, Positions, Requests / routing and the other type filters took 2 to 7 seconds; they now take a few milliseconds. This uses a new index, which existing databases build in the background shortly after the first start (a few seconds and about 70 MB on that log).

### Fixes

- Sending a direct message to a MeshCore node that is not in the radio's contact list now says so, and says what fixes it. It was reported as a general failure with an error reference.
- Stats: packets that name no sender are counted as traffic, not as a node, in "busiest node" and the node count.
- A MeshCore request is no longer stamped with a position. Only adverts carry one.

### Memory

- **Much less memory on Linux.** The C library keeps a separate pool of freed memory for every few threads and almost never gives it back, so a dashboard with dozens of request threads ended up holding hundreds of megabytes it was not using. MeshConsole now limits those pools to two and returns unused memory to the system every five minutes. Under the same heavy load against a log of 1.5 million packets, the process settled at about 500 MB instead of 1.4 GB, at the same speed.
- Nothing changes on other systems. `MALLOC_ARENA_MAX` in the environment overrides the limit, and `MESHCONSOLE_MEMORY_TUNING=0` turns both measures off.

### API

- `GET /packets?positions=1` returns packets that carry a position from either network; `port_exclude=A,B` leaves port names out.
- MeshCore packets in `/packets` carry `sender` and `target_node` objects (`hash` or `key`, `name`, `candidates`, `confidence`, `node_id` when known, `exact` for a sender named by its key) and `channel_hash` for group packets. `sender_node` is unchanged.
- A send to an unknown MeshCore recipient answers `409` with `unknown_recipient: true`.

## 4.0.2 (2026-12-07)

- **Maps open by themselves.** A node's details and a position packet's details now show the map straight away; the extra "Show on map" click is gone.
- **Expand maps** in Live: a new toolbar button puts a map under every packet in the list that carries a position. Only the rows on screen load a map, and the choice is kept in the address (`maps=1`) so it can be bookmarked. It combines with the filters: with "Unique locations" it shows where every node last reported from.
- **New brand mark**, matching the logo: four linked nodes and two radio waves, in the side rail, the phone's top bar and the app icon. The rail now also carries "by M9WAV", the version and a link to the source on GitHub; the same credit is in the phone's "More" sheet and in Settings.

## 4.0.1 (2026-12-07)

- **Return visits load at once.** Scripts, styles and fonts are now served from an address that includes their version, so browsers keep them for good. After the first visit, opening the dashboard fetches only the page and its data; before, about 60 small files were re-checked on every page view. Behind a reverse proxy that reaches MeshConsole over a slow or lossy link, those checks could stall a page for seconds or stop it loading.
- The installed app (service worker) answers those files from its own cache, so the interface also opens when the server is briefly unreachable.
- `/api/health` no longer scans the packet index, which took a noticeable fraction of a second on large databases.
- Stopping the service no longer prints a logging error when the stop signal arrives twice, as it does under systemd. The signal handler now only asks the main thread to shut down.

## 4.0.0 (2026-12-07)

A rebuild of the interface, the server and the radio handling. Existing `config.ini` files and databases work unchanged; see "Upgrading" at the end.

### New interface

- Rewritten front end: a full-width console layout, dark by default with a light theme, a density setting, a command palette (`Ctrl`/`⌘`+`K`) and proper phone support with bottom navigation.
- Five destinations replace eleven tabs: **Live**, **Chat**, **Nodes**, **Topology** and **Stats**, plus **Tools** and **Settings**. Every view and filter has its own URL.
- **Live** is a dense one-line-per-packet log. New packets are added without redrawing the list, there is a pause button and a "new packets" pill when you have scrolled away, and history loads as you scroll. Clicking a row opens the decoded packet, its route, a map for positions and the raw JSON.
- **Node details from anywhere**: clicking any node name opens a drawer with last-heard state, position, telemetry history charts, neighbours and recent packets.
- **Chat** merges channels and direct messages, with unread counts, drafts, a per-network byte counter, real sent/failed states with retry, and in-thread search. Channel management acts on the right network and radio when two share a channel name.
- **Topology** combines the map (clustered, with link lines and live packet trails), the route graph (neighbourhood focus, radio filter) and **Mesh Cinema**, the time-window replay, now with a timeline, scrubbing and keyboard control.
- **Stats** redrawn: packet rate over time, traffic by type, network split, per-radio telemetry and a server and database panel.
- **Tools**: traceroute with a hop-by-hop result and session history, MeshCore flood advert, authenticated export, and alerts.
- Route hops are a consistent component everywhere, with a popover showing candidates and confidence. Clicking a hop to filter by it now works reliably.
- No CDN dependencies. Leaflet, D3, icons and fonts ship with MeshConsole; Bootstrap and Chart.js are gone. Only map tiles are fetched from elsewhere. Scripts and styles are served compressed.
- Keyboard access, visible focus, screen-reader announcements for notices, reduced-motion support and AA contrast throughout.

### Security and privacy

- **Stored cross-site scripting fixed.** Node names, channel names and message text arrive from untrusted radios and were inserted into the page as HTML in many places. All output is now escaped by construction, and a strict Content-Security-Policy forbids inline script.
- **Direct messages are no longer readable without signing in.** Previously they could be fetched through the packet feed, filtered packet queries and export.
- **Sending fails closed.** With no password, or the placeholder `changeme`, transmit features are disabled instead of open. `allow_unauthenticated_send = true` restores the old behaviour for private machines.
- Login is rate limited per address, compared in constant time, and can use a salted hash (`meshconsole hash-password`, `auth_password_hash`).
- Sessions survive restarts; cookies are HttpOnly and SameSite, and Secure over HTTPS. All state-changing requests require a custom header, which blocks cross-site form posts.
- Export, traceroute results and alerts require a login. `public_read = false` puts the whole dashboard behind the login.
- Request parameters are validated and clamped, error responses no longer include internal details, and sending is rate limited to protect airtime.
- `trusted_proxies` makes client addresses and HTTPS detection correct behind a reverse proxy; `trusted_proxy_ips` limits that trust to named proxies when the port is also reachable directly.
- Optional first-run setup (`first_run_setup`, off by default): on a LAN-only box, the first visitor from the local network chooses the operator password in the browser. It can be changed in Settings; `meshconsole reset-password` clears it.

### Reliability

- **Per-radio supervision.** Each radio has its own health check, failure debounce and reconnect backoff. A radio that is missing at start-up no longer stops MeshConsole; it is retried in the background while the dashboard and the other radios run.
- Meshtastic link loss is now actually detected (the previous check could never fire) and reconnects promptly.
- A radio whose link keeps dropping is retried with growing delays rather than on every drop, and MeshCore radios are left alone for at least two minutes after each reconnect.
- MeshCore: a radio that fails to answer is no longer reported as connected; contact lists are read safely across threads; a stale path could be attached to the wrong message, which is fixed.
- Meshtastic: a connection attempt that times out no longer leaves the serial port locked, which used to make every later attempt fail until a restart.
- Packets are processed on one worker thread instead of inside the radio event loops, so a slow database write no longer stalls serial reads.
- Traceroute is tracked per request and completes correctly on Meshtastic (it previously always waited for the full timeout).
- Sending a message reports failure when it fails, instead of always reporting success.
- A crash under concurrent requests caused by a shared decompression context is fixed.
- Clean shutdown order: radios, then the worker, then the database.

### Database

- **Retention**: `max_age_days`, `max_db_size_mb` and `messages_max_age_days`. Pruning runs in small background batches and always keeps chat history (unless asked) and each node's most recent position and announcement. Off by default.
- `meshconsole db info | prune | compact` for maintenance.
- Read queries use their own read-only connections and no longer wait behind packet writes.
- New databases shrink automatically after pruning; existing ones can be compacted once with `meshconsole db compact`.
- Faster statistics and filtered queries on large databases.

### New features

- **Alerts** (`[Alerts]`): node offline, low battery, radio disconnect and channel keywords, delivered to a Discord, Slack or generic JSON webhook and listed in the web UI.
- **Hot-plug** (`[Backend] mode = auto`): radios are detected on USB at any time, including after start-up.
- **Node telemetry history** and node summaries (`/api/node/<id>`, `/api/node/<id>/telemetry`), and a health endpoint (`/api/health`).
- **`meshconsole serve`**, a `--config` option and `MESHCONSOLE_CONFIG`. The built-in server is now production grade (waitress).
- **`meshconsole.wsgi:application`** as a supported gunicorn entry point.
- **Raspberry Pi image**: a ready-to-flash appliance for 64-bit Pi boards. Radios are detected automatically, Wi-Fi is set up from a phone through a temporary "MeshConsole-Setup" network, and the operator password is chosen in the browser. The build scripts and their tests are in `pi-image/`.
- `[Database] file` and `[Logging] file` are honoured.

### Internals

- `core.py` split into focused modules (supervisor, devices, route decoding, route learning, graph building, packet store, live stream, alerts).
- Test suite grown from 126 to over 650 tests, now covering the web layer, the supervisor, both radio backends, retention and the front end's safety rules, plus 155 for the Raspberry Pi image.
- Continuous integration on Python 3.10 to 3.13; tagged releases build the wheel and the Pi image.

### Removed

- The legacy standalone `meshconsole.py`, its template, `install.sh` and `requirements.txt`. Install the package and use the `meshconsole` command.
- Python 3.9 support.

### Upgrading

- `pip install -U "meshconsole[all]"` and restart. Hard-refresh the browser if the old interface is still shown.
- Set a real `auth_password` if you want to send from the web UI.
- Behind a reverse proxy, add `[Web] trusted_proxies = 1`.
- With gunicorn, switch to `meshconsole.wsgi:application` and raise `--threads` to about 32.

## 3.15.x (2026-05 to 2026-11)

- 3.15.3: closed a gap in live-stream reconnection.
- 3.15.2: gzip responses, faster queries, route-decode cache.
- 3.15.1: OpenStreetMap basemap.
- 3.15.0: Mesh Cinema time lapse, zstd-compressed packets, live node table, installable PWA.

## 3.14.x (2026-04 to 2026-05)

Channel management and messaging: channel list with per-network badges, channel configuration, linkified messages, more robust MeshCore sending, route-hop candidate gating on local-mesh evidence.

## 3.10 to 3.13 (2026-03 to 2026-04)

Performance overhaul (bulk name resolution, response caching, WAL, composite indexes), candidate-level adjacency scoring for the route graph, real-time push over server-sent events, device telemetry cards, multi-device stability.

## 3.0 to 3.9 (2026-03)

MeshCore backend and dual mode (3.0), USB auto-detection (3.1), unlimited devices (3.2), route intelligence and the mesh graph (3.4), geographic route disambiguation (3.5), smart graph filtering (3.6), mesh map (3.7), private messaging (3.8), deep packet decoding (3.9).
