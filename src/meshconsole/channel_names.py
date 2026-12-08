"""The built-in list of public MeshCore channel names.

Public "hashtag" channels are joined by name, and the names people choose follow
a few plain conventions: mostly lowercase, several words either run together or
joined with hyphens (``#isleofwight``, ``#high-wycombe``), and an area's name
with a short suffix for a side channel (``#devon-chat``, ``#essexmesh``).  So
this module holds everyday subjects and the names of places as plain words, and
writes out the spellings from those conventions.

A name of several words is written with its word boundaries showing
(``#IsleOfWight``), so that the capitalisations matched for every name -- see
``meshcore_channels.case_variants`` -- include the all-lowercase form most
channels run under as well as the capitalised ones.

Everything here is general knowledge: words anyone would try, and places on the
map.  The names of particular groups, clubs and nets are not built in; those are
picked up from the air when somebody mentions one in open chat (see
``meshcore_channels.ChannelBook.learn``).  Either way a name only ever makes a
channel *readable* -- nothing is shown until its traffic is actually heard.

An operator can add any channel with ``[Channels] recognise`` and drop any with
``[Channels] exclude``.

Author: M9WAV
License: MIT
"""

from __future__ import annotations

# Everyday subjects.  One word each, written with capitals only where the word
# is commonly seen with them.
GENERAL = """
public test testing chat general local random social
news weather wx alerts warnings emergency help
ping echo bot bots
radio ham HamRadio AmateurRadio pmr pmr446 cb dmr aprs dx sota pota raynet
mesh MeshCore meshtastic lora reticulum repeaters nodes wardriving
hiking walking cycling sailing camping
music jokes quiz tech
uk gb eu europe
""".split()

# Nations, regions and counties.  These also get the side-channel suffixes.
UK_AREAS = [
    # Nations and the usual regions
    "england", "scotland", "wales", "cymru", "ireland", "northern ireland", "ulster",
    "south west", "south east", "north west", "north east", "west country",
    "midlands", "east midlands", "west midlands", "east anglia", "east of england",
    "southern england", "northern england", "south coast", "home counties",
    "thames valley", "wessex", "yorkshire", "yorkshire and humber", "humber",
    "humberside", "north wales", "south wales", "mid wales", "west wales",
    "wales and west", "highlands", "highlands and islands", "borders",
    "central belt",
    # Neighbouring counties that share a channel in this part of the world
    "devon and cornwall", "cornwall and devon", "avon and somerset",
    # England's counties
    "bedfordshire", "berkshire", "buckinghamshire", "cambridgeshire", "cheshire",
    "cornwall", "cumbria", "derbyshire", "devon", "dorset", "durham",
    "county durham", "east riding", "east sussex", "east yorkshire", "essex",
    "gloucestershire", "greater london", "greater manchester", "hampshire",
    "herefordshire", "hertfordshire", "isle of wight", "kent", "lancashire",
    "leicestershire", "lincolnshire", "merseyside", "norfolk", "north yorkshire",
    "northamptonshire", "northumberland", "nottinghamshire", "oxfordshire",
    "rutland", "shropshire", "somerset", "south yorkshire", "staffordshire",
    "suffolk", "surrey", "sussex", "tyne and wear", "tyneside", "wearside",
    "teesside", "warwickshire", "west sussex", "west yorkshire", "wiltshire",
    "worcestershire",
    # Wales
    "clwyd", "dyfed", "gwent", "gwynedd", "powys", "glamorgan", "ceredigion",
    "pembrokeshire", "carmarthenshire", "monmouthshire", "flintshire",
    "denbighshire",
    # Scotland
    "fife", "lothian", "ayrshire", "lanarkshire", "aberdeenshire", "tayside",
    "grampian", "strathclyde", "moray", "angus", "argyll", "perthshire",
    "dumfries and galloway",
    # Northern Ireland
    "antrim", "armagh", "down", "fermanagh", "londonderry", "tyrone",
]

# County short forms, islands, hills and moors: written as they are, no suffixes.
UK_OTHER_AREAS = [
    "beds", "berks", "bucks", "cambs", "glos", "hants", "herts", "lancs", "leics",
    "lincs", "northants", "notts", "oxon", "salop", "staffs", "wilts", "worcs",
    "yorks", "iow", "iom",
    "isle of man", "scilly", "isles of scilly", "jersey", "guernsey",
    "channel islands", "orkney", "shetland", "hebrides", "anglesey", "skye",
    "dartmoor", "exmoor", "bodmin moor", "mendip", "mendips", "quantocks",
    "blackdowns", "purbeck", "cotswolds", "chilterns", "new forest", "south downs",
    "north downs", "peak district", "lake district", "lakes", "pennines", "dales",
    "yorkshire dales", "north york moors", "snowdonia", "eryri", "brecon beacons",
    "cairngorms", "fens", "broads", "solent",
]

# Every city in the UK, the larger towns, and the cities of Ireland.
UK_TOWNS = """
bath birmingham bradford brighton bristol cambridge canterbury carlisle
chelmsford chester chichester colchester coventry derby doncaster durham ely
exeter gloucester hereford hull lancaster leeds leicester lichfield lincoln
liverpool london manchester newcastle norwich nottingham oxford peterborough
plymouth portsmouth preston ripon salford salisbury sheffield southampton
southend stoke sunderland truro wakefield wells westminster winchester
wolverhampton worcester york
bangor cardiff newport swansea wrexham
aberdeen dundee dunfermline edinburgh glasgow inverness perth stirling
belfast derry lisburn newry
dublin cork galway limerick waterford
reading northampton luton bolton bournemouth swindon huddersfield poole
middlesbrough blackpool stockport ipswich telford slough blackburn oldham
rotherham warrington watford basildon crawley gillingham cheltenham eastbourne
rochdale maidstone basingstoke worthing solihull woking stevenage mansfield
barnsley chesterfield darlington hartlepool grimsby harrogate halifax burnley
wigan bury birkenhead southport scunthorpe nuneaton rugby stafford shrewsbury
bedford hastings guildford weymouth gateshead walsall dudley redditch tamworth
lowestoft aylesbury bracknell farnborough aldershot folkestone dover ashford
margate dartford harlow kettering corby loughborough newbury andover
scarborough stockton crewe macclesfield runcorn widnes barrow kendal
barry neath bridgend llanelli aberystwyth carmarthen llandudno rhyl caerphilly
pontypridd
paisley livingston hamilton kirkcaldy ayr kilmarnock dumfries falkirk greenock
oban
ballymena coleraine omagh enniskillen craigavon
""".split() + [
    "milton keynes", "st albans", "st helens", "st asaph", "st davids",
    "tunbridge wells", "high wycombe", "hemel hempstead", "sutton coldfield",
    "west bromwich", "great yarmouth", "kings lynn", "weston super mare",
    "merthyr tydfil", "east kilbride", "fort william",
]

# The South West in more detail.
SOUTH_WEST_TOWNS = """
torbay torquay paignton brixham barnstaple bideford ilfracombe tiverton
okehampton tavistock ivybridge totnes dartmouth kingsbridge dawlish teignmouth
exmouth sidmouth honiton axminster crediton holsworthy
falmouth penzance newquay bodmin camborne redruth helston launceston bude
liskeard saltash hayle padstow wadebridge looe fowey lizard
taunton yeovil bridgwater minehead ilminster chard wellington glastonbury frome
bridport swanage wareham blandford sherborne shaftesbury dorchester
cirencester stroud tewkesbury
""".split() + [
    "newton abbot", "st austell", "st ives", "lands end", "lyme regis",
    "shepton mallet",
]

# The nearest neighbours across the water: in English, in their own language,
# and by country code.
NEIGHBOURS = """
france fr netherlands nederland nl belgium belgie be germany deutschland de
eire ie
""".split()

# Side channels an area's name is given: "#devon-chat", "#essexmesh".
AREA_SUFFIXES = ("-chat", "Mesh")

# Words that often keep a small letter inside a run-together name
# ("#CornwallandDevon").
SMALL_WORDS = frozenset({"and", "of", "the", "on", "upon", "super"})


def _cap(word: str) -> str:
    return word[:1].upper() + word[1:]


def spellings(phrase: str) -> list[str]:
    """The ways a name is written as one channel name.

    One word is used as it stands.  Several words are run together with each
    word's capital showing (``IsleOfWight``), the same with the small words left
    small (``IsleofWight``), and joined with hyphens (``isle-of-wight``)."""
    words = phrase.split()
    if len(words) < 2:
        return words
    joined = "".join(_cap(w) for w in words)
    relaxed = "".join(w if w in SMALL_WORDS else _cap(w) for w in words)
    out = [joined]
    if relaxed != joined:
        out.append(relaxed)
    out.append("-".join(words))
    return out


def builtin_names() -> tuple[str, ...]:
    """Every built-in channel name, each with its leading '#'."""
    names: list[str] = []
    seen: set[str] = set()

    def add(name: str) -> None:
        if name and name not in seen:
            seen.add(name)
            names.append(name)

    for word in GENERAL:
        add(word)
    for area in UK_AREAS:
        forms = spellings(area)
        for form in forms:
            add(form)
        add(forms[0] + AREA_SUFFIXES[0])
        add(_cap(forms[0]) + AREA_SUFFIXES[1])
    for group in (UK_OTHER_AREAS, UK_TOWNS, SOUTH_WEST_TOWNS):
        for place in group:
            for form in spellings(place):
                add(form)
    for word in NEIGHBOURS:
        add(word)
    return tuple("#" + n for n in names)
