"""The built-in list of public MeshCore channel names.

Public "hashtag" channels are joined by name, and the names people choose follow
a few plain conventions: mostly lowercase, several words either run together or
joined with hyphens (``#isleofwight``, ``#high-wycombe``), and an area's name
with a short suffix for a side channel (``#devon-chat``, ``#essexmesh``).  So
instead of a hand-written list of spellings, this module holds subjects and
places as plain words and writes out the spellings people actually use.

A name of several words is written with its word boundaries showing
(``#IsleOfWight``), so that the capitalisations matched for every name -- see
``meshcore_channels.case_variants`` -- include the all-lowercase form most
channels run under as well as the capitalised ones.

It is a list of public names -- subjects, and places on the map -- and nothing
more: several hundred of them, not a dictionary, and never an attempt to find
the key of a private channel.  Left out on purpose: channels named after a
person or a callsign, and channels about someone's identity, health, faith or
politics.  An operator can add any channel with ``[Channels] recognise`` and
drop any with ``[Channels] exclude``.

Author: M9WAV
License: MIT
"""

from __future__ import annotations

# Subjects: channels in common use wherever MeshCore is.  One word each, written
# with capitals only where a name is commonly seen with them.
GENERAL = """
public test testing chat general local localchat justchat onlychat
news weather wx warnings emergency
wardriving ping echo bot bots
ham HamRadio radio AmateurRadio amatureradio pmr pmr446 dmr DMRchat
dx dxspots qrz sota pota aprs adsb flightradar24 balloons frequencies
repeaters repeaterdesign
MeshCore meshcore-uk meshtest ukmeshtest meshmonday justmeshthings
meshtastic reticulum hubnet MeshCQ mc-radar
raynet raynet-uk scoutradio scoutsuk oarc emfcamp
3dprinting music books jokes cricket hiking uk-hiking
preppers ukpreppers communityresilience
uk gb eu europe
""".split()

# Nations, regions and counties.  These also get the side-channel suffixes.
UK_AREAS = [
    "england", "scotland", "wales", "cymru", "ireland", "northern ireland",
    "south west", "south east", "north west", "north east", "west country",
    "midlands", "east midlands", "west midlands", "east anglia", "east of england",
    "southern england", "northern england", "south coast", "home counties",
    "thames valley", "wessex", "yorkshire", "yorkshire and humber", "humber",
    "north wales", "south wales", "mid wales", "west wales", "wales and west",
    "highlands", "borders",
    "bedfordshire", "berkshire", "buckinghamshire", "cambridgeshire", "cheshire",
    "cornwall", "cumbria", "derbyshire", "devon", "dorset", "durham",
    "county durham", "east sussex", "east yorkshire", "essex", "gloucestershire",
    "greater manchester", "greater london", "hampshire", "herefordshire",
    "hertfordshire", "isle of wight", "kent", "lancashire", "leicestershire",
    "lincolnshire", "merseyside", "norfolk", "north yorkshire", "northamptonshire",
    "northumberland", "nottinghamshire", "oxfordshire", "rutland", "shropshire",
    "somerset", "south yorkshire", "staffordshire", "suffolk", "surrey", "sussex",
    "tyne and wear", "tyneside", "teesside", "warwickshire", "west sussex",
    "west yorkshire", "wiltshire", "worcestershire",
    "gwynedd", "powys", "ceredigion", "pembrokeshire", "carmarthenshire", "gwent",
    "glamorgan", "fife", "lothian", "ayrshire", "lanarkshire", "aberdeenshire",
    "tayside", "moray", "argyll", "perthshire", "antrim", "armagh", "tyrone",
    "fermanagh",
]

# Short forms, islands, hills and moors: written as they are, no suffixes.
UK_OTHER_AREAS = [
    "beds", "berks", "bucks", "cambs", "glos", "hants", "herts", "lancs", "leics",
    "lincs", "northants", "notts", "oxon", "staffs", "wilts", "worcs", "yorks",
    "norniron", "sco", "iom", "iow", "solent",
    "isle of man", "scilly", "isles of scilly", "jersey", "guernsey",
    "channel islands", "orkney", "shetland", "hebrides", "anglesey", "skye",
    "dartmoor", "exmoor", "bodmin moor", "mendip", "mendips", "quantocks",
    "blackdowns", "purbeck", "cotswolds", "chilterns", "new forest", "south downs",
    "north downs", "peak district", "lake district", "lakes", "pennines", "dales",
    "yorkshire dales", "north york moors", "snowdonia", "eryri", "fens", "broads",
]

# Cities and towns across the UK and Ireland.
UK_TOWNS = """
london birmingham manchester liverpool leeds sheffield bristol newcastle
sunderland nottingham leicester coventry bradford hull stoke wolverhampton derby
southampton portsmouth brighton reading northampton luton swindon oxford
cambridge norwich ipswich peterborough york bath gloucester cheltenham worcester
hereford shrewsbury telford chester warrington preston blackpool bolton bury
rochdale oldham stockport wigan blackburn burnley lancaster carlisle
middlesbrough darlington harrogate huddersfield wakefield doncaster rotherham
barnsley halifax scunthorpe grimsby lincoln mansfield chesterfield worksop
stafford lichfield walsall dudley solihull redditch rugby warwick bedford
stevenage watford hertford chelmsford colchester southend basildon brentwood
maidstone canterbury dover folkestone ashford dartford hastings eastbourne
crawley worthing chichester guildford woking slough windsor basingstoke
winchester andover salisbury bournemouth poole weymouth dorchester
harrow bromley upminster morley glossop congleton rossendale godalming
sittingbourne royston cranfield tadley highworth melton wirral lowestoft
cardiff swansea newport wrexham bangor aberystwyth
edinburgh glasgow aberdeen dundee inverness stirling perth airdrie
belfast derry lisburn dublin cork galway limerick
""".split() + [
    "milton keynes", "st albans", "tunbridge wells", "high wycombe",
    "weston super mare", "melton mowbray",
]

# The South West in more detail.
SOUTH_WEST_TOWNS = """
plymouth exeter torbay torquay paignton brixham barnstaple bideford ilfracombe
tiverton okehampton tavistock ivybridge totnes dartmouth kingsbridge dawlish
teignmouth exmouth sidmouth honiton axminster crediton holsworthy winkleigh
dolton truro falmouth penzance newquay bodmin camborne redruth helston
launceston bude liskeard saltash hayle padstow wadebridge looe fowey lizard
taunton yeovil bridgwater minehead ilminster chard wellington glastonbury frome
bridport swanage wareham blandford sherborne shaftesbury cirencester stroud
tewkesbury
""".split() + [
    "newton abbot", "st austell", "st ives", "lands end", "lyme regis",
    "shepton mallet",
]

# Names that are not a single place: neighbours sharing a channel, a region's
# side channels, local nets.
UK_EXTRA = [
    "cornwall and devon", "devon and cornwall",
] + """
walesandwest-test walesandwest-wx somerset-swsw mendip-south
beds-bucks-northants blackwatervalley sussexcoast southderbyshire yorksregion
yorkshirenet thenorf northdorsetpmr northmesh oxmesh bsmesh essexham
redditch-hams radioxford lincstest bromleytest
""".split()

# Large communities elsewhere.
WORLD = """
nl nederland gelderland utrecht grunn dk fr bretagne alsace normandie
suisse suisse-romande switzerland austria berlin hamburg stuttgart dresden
niedersachsen lisboa porto setubal aveiro praha brno serbia srbija slovenija
ita torino alberta calgary ottawa seattle pdx kansascity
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
    for group in (UK_OTHER_AREAS, UK_TOWNS, SOUTH_WEST_TOWNS, UK_EXTRA):
        for place in group:
            for form in spellings(place):
                add(form)
    for word in WORLD:
        add(word)
    return tuple("#" + n for n in names)
