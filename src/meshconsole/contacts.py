"""Room in a MeshCore radio's list of contacts.

A companion radio keeps a list of the nodes it has heard announce
themselves: 350 of them on most boards.  Once the list is full the radio
takes no more (unless it has been set to write over its oldest), and a node
that is not on the list cannot be sent a message, nor a repeater be asked
which regions it passes on.

With ``[Contacts] clear_stale`` on, the station goes through each radio's
list a few times a day and takes out the contacts that have gone:

* a contact is **stale** when it has been neither heard nor seen passing a
  packet on for ``stale_days`` days (30 unless set: the same period after
  which the site stops listing a node).  The station's own record of who was
  heard decides, together with the time the radio last changed the contact,
  whichever is later, so a node heard while the station was down counts as
  heard;
* when that leaves fewer than ``keep_free`` places free, the contacts silent
  longest go as well until there are that many, but never one heard within
  the last day;
* a contact marked as a favourite on the radio, and one the station has
  exchanged direct messages with, is never taken out.

A node taken out comes back by itself the next time the radio hears it
announce itself, if the radio adds what it hears.  Nothing here talks to a
radio: :func:`choose` only says which contacts would go.
"""

from __future__ import annotations

STALE_DAYS = 30         # silent this long, a contact is stale
KEEP_FREE = 10          # places kept free in a radio's list
FRESH_HOURS = 24        # heard this recently, a contact is never taken out for room
CHECK_HOURS = 6         # how often a radio's list is gone through
FAVOURITE = 0x01        # the bit a radio sets on a contact its owner marked

DAY = 86400.0


def node_id(key: str) -> str:
    """The id the station files a MeshCore node under, from its public key."""
    return f"mc:{str(key or '')[:12].lower()}"


def last_seen(contact: dict, key: str, heard: dict, now: float, since: float | None) -> float | None:
    """When a contact was last heard, in seconds; ``None`` when nothing says.

    ``heard``: ``{node id: seconds}`` from the station's record, which begins
    at ``since``.  The radio's own time for the contact is taken only when it
    is a time that can be: a radio whose clock ran ahead leaves times in the
    future, and those say nothing.
    """
    ours = heard.get(node_id(key))
    theirs = contact.get('lastmod')
    if not isinstance(theirs, (int, float)) or isinstance(theirs, bool) or theirs <= 0 or theirs > now + DAY:
        theirs = None
    if ours is None and theirs is None:
        # Never in the record: it cannot have been heard since the record began.
        return float(since) if since is not None and since <= now else None
    return float(max(t for t in (ours, theirs) if t is not None))


def choose(contacts: dict, heard: dict, now: float, room: int | None, stale_days: float = STALE_DAYS,
           keep_free: int = KEEP_FREE, keep=(), since: float | None = None) -> dict:
    """Which of a radio's contacts to take out.

    ``contacts``: ``{public key: contact}`` as the radio gives them.
    ``room``: how many the radio can hold, ``None`` when it did not say (no
    contact is then taken out for room).  ``keep``: ids of nodes never to
    take out.  Returns::

        {'held': 350, 'room': 350,
         'stale': [{'key': ..., 'name': ..., 'days': 41.5}, ...],     # longest silent first
         'for_room': [...],                                           # the same, taken out for room only
         'favourites': 2, 'messaged': 5, 'undated': 0,                # contacts left alone, and why
         'free': 160}                                                 # places free once they are gone
    """
    keep = {str(k).lower() for k in keep}
    limit = now - max(0.0, float(stale_days)) * DAY
    stale, rest, favourites, messaged, undated = [], [], 0, 0, 0
    for key, contact in contacts.items():
        if not isinstance(contact, dict):
            continue
        key = str(contact.get('public_key') or key or '').lower()
        flags = contact.get('flags')
        if isinstance(flags, int) and not isinstance(flags, bool) and flags & FAVOURITE:
            favourites += 1
            continue
        if node_id(key) in keep:
            messaged += 1
            continue
        seen = last_seen(contact, key, heard, now, since)
        if seen is None:
            undated += 1                    # nothing says when: left alone
            continue
        entry = {'key': key, 'name': str(contact.get('adv_name') or '') or key[:12],
                 'days': round(max(0.0, now - seen) / DAY, 1), '_seen': seen}
        (stale if seen <= limit else rest).append(entry)
    stale.sort(key=lambda e: e['_seen'])
    held = sum(1 for c in contacts.values() if isinstance(c, dict))
    for_room = []
    if isinstance(room, int) and not isinstance(room, bool) and room > 0 and keep_free > 0:
        short = min(int(keep_free), room) - (room - (held - len(stale)))
        if short > 0:
            settled = [e for e in rest if e['_seen'] <= now - FRESH_HOURS * 3600]
            settled.sort(key=lambda e: e['_seen'])
            for_room = settled[:short]
    for entry in stale + for_room:
        del entry['_seen']
    left = held - len(stale) - len(for_room)
    return {
        'held': held, 'room': room if isinstance(room, int) and not isinstance(room, bool) and room > 0 else None,
        'stale': stale, 'for_room': for_room,
        'favourites': favourites, 'messaged': messaged, 'undated': undated,
        'free': (room - left) if isinstance(room, int) and not isinstance(room, bool) and room > 0 else None,
    }


def told(name: str, report: dict, stale_days: float, keep_free: int) -> str:
    """One line for the log about a radio's list having been gone through."""
    held, room = report.get('held', 0), report.get('room')
    of = f"{held} of {room}" if room else f"{held}"
    stale, for_room = report.get('stale') or [], report.get('for_room') or []
    only = report.get('report_only')
    if not stale and not for_room:
        free = report.get('free')
        return (f"Contacts on {name}: {of} held, none silent for {stale_days:g} days"
                + (f"; {free} places free" if free is not None else ""))
    took = report.get('taken')
    parts = []
    if stale:
        parts.append(f"{len(stale)} not heard for {stale_days:g} days")
    if for_room:
        parts.append(f"{len(for_room)} more, silent longest, to keep {keep_free} places free")
    line = f"Contacts on {name}: {of} held. " + ("Would take out " if only else "Took out ") + " and ".join(parts)
    if not only and took is not None and took != len(stale) + len(for_room):
        line += f" ({took} of them: the radio kept the rest)"
    longest = (stale + for_room)[:3]
    if longest:
        line += ". Silent longest: " + ", ".join(f"{e['name']} ({e['days']:g} days)" for e in longest)
    kept = [f"{report[k]} {word}" for k, word in (('favourites', 'favourites'), ('messaged', 'messaged with'))
            if report.get(k)]
    if kept:
        line += ". Left alone: " + ", ".join(kept)
    if only:
        line += ". Nothing was changed ([Contacts] clear_stale = report)"
    elif report.get('free_now') is not None:
        line += f". {report['free_now']} places free now"
    return line
