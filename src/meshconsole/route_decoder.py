"""
MeshConsole Route Decoder
-------------------------
Turns a MeshCore path (hex string of per-hop key hashes) into named hops,
using live contacts, the nodes_live table and learned adjacency.

Author: M9WAV
License: MIT
"""

import logging
import threading
import time

from meshconsole.backend.base import contacts_snapshot
from meshconsole.models import BackendType

logger = logging.getLogger(__name__)


class RouteDecoder:
    """Decodes MeshCore paths for one orchestrator.

    ``host`` supplies ``backends``, ``db_handler`` and ``route_analyzer``
    (read on every call, so replacing them on the host is honoured).
    ``build_lookup`` lets the host interpose on lookup-table construction.
    ``current``, given the first twelve characters of a node's key, says
    whether the node is still about (heard or seen relaying within the
    station's period); a node that is not is not offered as a hop, unless a
    packet names it outright by two or three bytes no other candidate has.
    On one station's traffic that took the names this decoder was sure of
    for one-byte hops from 55 right in 100 to 74.

    Called from the packet worker and from web request threads; all cache
    state is guarded by one lock so a table built against old contacts can
    never be stored after another thread has invalidated the generation.
    """

    # Eligibility thresholds for hop-resolution candidates.
    # A candidate enters the lookup only if at least one of these holds —
    # otherwise it's treated as a flood-only stranger that would poison the
    # hash bucket. See build_route_lookup() for the rationale.
    HOP_MIN_NODEINFO_COUNT = 3
    HOP_MAX_PATH_LEN = 4
    HOP_GEO_RANGE_KM = 150
    CACHE_MAX = 8192

    def __init__(self, host, build_lookup=None, nodeinfo_ttl: float = 10.0, current=None):
        self._host = host
        self._current = current
        self._build_lookup = build_lookup or self.build_route_lookup
        self._lock = threading.RLock()
        self._nodeinfo_cache_ttl = nodeinfo_ttl
        self._nodeinfo_parsed_cache = None      # (timestamp, [entries])
        self._nodeinfo_evidence_cache = None    # (timestamp, {full_key: evidence})
        self._cache: dict[tuple, list[dict]] = {}
        self._gen: int = -1                     # contacts generation the caches belong to
        self._lookups: dict[int, tuple] = {}    # hash_size -> (lookup, local_coords, ids)
        self._built: float = 0.0                # when the current generation started

    @property
    def backends(self):
        return self._host.backends

    @property
    def db_handler(self):
        return self._host.db_handler

    @property
    def route_analyzer(self):
        return self._host.route_analyzer

    def get_nodeinfo_entries(self):
        """Return cached, pre-parsed NODEINFO entries.

        Each entry is ``{full_key, name, path_len, has_gps}``. Reads from the
        ``nodes_live`` materialised table (v3.15.0) — populated incrementally
        on every NODEINFO arrival, so this is now O(nodes) instead of
        O(packets). Cached for ``_nodeinfo_cache_ttl`` seconds to absorb the
        occasional flurry of decode_route calls.
        """
        now = time.time()
        cached = self._nodeinfo_parsed_cache
        if cached and (now - cached[0]) < self._nodeinfo_cache_ttl:
            return cached[1]

        rows = self.db_handler.fetch_nodes_live(backend='meshcore')
        entries = [
            {
                'full_key': r['full_key'],
                'name': r['name'] or r['full_key'][:12],
                'path_len': r['min_path_len'],
                'has_gps': r['has_gps'],
            }
            for r in rows
            if r['full_key'] and (r['name'] or r['full_key'])
        ]
        self._nodeinfo_parsed_cache = (now, entries)
        return entries

    def build_route_lookup(self, hash_size: int) -> tuple[dict, tuple, dict]:
        """Return ``(lookup, local_coords, ids)`` for ``decode_route``.

        ``lookup`` maps a hash byte (or hash_size bytes hex) to candidate node
        names eligible to be a real hop in our local mesh; ``ids`` maps the
        same hash to the matching ``mc:<pubkey prefix>`` node IDs, index for
        index.

        Eligibility uses GPS as authoritative when valid, and falls back to
        reception evidence when GPS is missing:

          • Valid GPS + within HOP_GEO_RANGE_KM of any local node → accept.
          • Valid GPS + outside the range → reject. Reception count cannot
            override geography: a node 250 km away that sends many adverts
            still racks up high count via flooding, but it is not a real
            hop in our local mesh.
          • Valid GPS + no local-node reference → charitably accept.
          • No GPS (or bogus 0,0) → use path_len ≤ HOP_MAX_PATH_LEN or
            count ≥ HOP_MIN_NODEINFO_COUNT as a locality proxy.
          • No GPS + no other evidence → reject (flood-only stranger).

        This stops both single-flood strangers (andypager: 1 advert,
        16-hop path, bogus GPS) and high-volume distant flooders (BAT11:
        18 adverts but 250 km away with valid GPS) from poisoning hash
        buckets in route trails.
        """
        # Make sure geography is loaded before judging eligibility: with an
        # empty coordinate cache every GPS node is "charitably" accepted and
        # the range filter is effectively off (as it was after each restart).
        try:
            self.route_analyzer._geo._ensure_fresh(self.backends, self.db_handler)
        except Exception as e:
            logger.debug(f"geo refresh failed: {e}")

        local_coords_list: list[tuple] = []
        for b in self.backends:
            if b.backend_type != BackendType.MESHCORE:
                continue
            dn = getattr(b, '_device_name', None)
            if dn:
                c = self.route_analyzer._geo.get_coords(dn)
                if c:
                    local_coords_list.append(c)
        haversine = self.route_analyzer._geo._haversine

        evidence = self.get_nodeinfo_evidence()

        def _eligible(full_key_lower: str, name: str, in_local_contacts: bool) -> bool:
            ev = evidence.get(full_key_lower, {})
            count = ev.get('count', 0)
            path_len = ev.get('path_len')
            has_gps = ev.get('has_gps', False)

            # GPS is authoritative when available — a far-away node can rack
            # up high reception count via flooding but is still far away.
            if has_gps:
                c = self.route_analyzer._geo.get_coords(name)
                if c and local_coords_list:
                    return any(
                        haversine(lc[0], lc[1], c[0], c[1]) <= self.HOP_GEO_RANGE_KM
                        for lc in local_coords_list
                    )
                return True  # GPS but no local reference — charitable

            # No GPS: fall back to reception evidence.
            if path_len is not None and path_len <= self.HOP_MAX_PATH_LEN:
                return True
            if count >= self.HOP_MIN_NODEINFO_COUNT:
                return True
            return False

        lookup: dict[str, list[str]] = {}
        ids: dict[str, list[str]] = {}
        seen_keys: set[str] = set()

        # Source 1: live MeshCore contacts (always eligible if device knows
        # them AND evidence supports — autoadd alone isn't enough since the
        # firmware adds every received advert).
        for backend in self.backends:
            if backend.backend_type != BackendType.MESHCORE:
                continue
            for prefix, contact in contacts_snapshot(backend):
                full_key = contact.get('_full_pub_key', '') or contact.get('public_key', '')
                if not full_key or len(full_key) < hash_size * 2:
                    continue
                fk_lower = full_key.lower()
                seen_keys.add(fk_lower)
                name = contact.get('adv_name', '') or prefix
                if not _eligible(fk_lower, name, in_local_contacts=True):
                    continue
                h = full_key[:hash_size * 2].lower()
                lookup.setdefault(h, []).append(name)
                ids.setdefault(h, []).append(f"mc:{fk_lower[:12]}")

        # Source 2: historical NODEINFO packets (fills gaps for nodes the
        # device hasn't autoadded — same eligibility gate applies).
        for entry in self.get_nodeinfo_entries():
            full_key = entry['full_key']
            fk_lower = full_key.lower()
            if fk_lower in seen_keys:
                continue
            if len(full_key) < hash_size * 2:
                continue
            seen_keys.add(fk_lower)
            if not _eligible(fk_lower, entry['name'], in_local_contacts=False):
                continue
            h = full_key[:hash_size * 2].lower()
            lookup.setdefault(h, []).append(entry['name'])
            ids.setdefault(h, []).append(f"mc:{fk_lower[:12]}")

        # A node no longer about is not offered.  Two or three bytes that one
        # candidate alone has name it outright, whenever it was last heard.
        current = self._current
        if current is not None:
            for h in list(lookup):
                if hash_size >= 2 and len(lookup[h]) == 1:
                    continue
                keep = [i for i, node_id in enumerate(ids[h]) if current(node_id[3:])]
                if len(keep) == len(ids[h]):
                    continue
                if not keep:
                    del lookup[h], ids[h]
                    continue
                lookup[h] = [lookup[h][i] for i in keep]
                ids[h] = [ids[h][i] for i in keep]

        return lookup, tuple(local_coords_list), ids

    def get_nodeinfo_evidence(self) -> dict[str, dict]:
        """Per-node evidence used to gate route-hop candidate eligibility.

        Returns ``{full_key_lower: {'count': int, 'path_len': int|None,
        'has_gps': bool, 'name': str}}``. Reads from ``nodes_live`` (v3.15.0).
        """
        now = time.time()
        cached = self._nodeinfo_evidence_cache
        if cached and (now - cached[0]) < self._nodeinfo_cache_ttl:
            return cached[1]

        evidence = {
            r['full_key']: {
                'count': r['nodeinfo_count'],
                'path_len': r['min_path_len'],
                'has_gps': r['has_gps'],
                'name': r['name'],
            }
            for r in self.db_handler.fetch_nodes_live(backend='meshcore')
            if r['full_key']
        }
        self._nodeinfo_evidence_cache = (now, evidence)
        return evidence

    def decode_route(self, path_hex: str, hash_size: int = 1) -> list[dict]:
        """Decode a MeshCore path to a list of hop dicts.

        The path field in MeshCore packets is a hex string of 1-byte hashes
        (one per hop).  Each hash is the first byte of that node's public key.
        By matching these against known contacts we can show which nodes a
        packet travelled through.

        Phase 1: Basic hash lookup against known contacts.
        Phase 2: For ambiguous hops, use learned adjacency patterns to rank
                 candidates and assign confidence scores.

        Returns:
            [{'hash': 'c6', 'name': 'NodeName', 'node_id': 'mc:c6a1...',
              'ambiguous': False, 'candidates': 1, 'confidence': 1.0,
              'observations': 0, 'candidate_names': ['NodeName']}, ...]

        ``node_id`` is the hop's node ID in the form the packet feed uses
        for ``from_id`` / ``to_id`` (so the UI can filter on it), or ``None``
        when the hop is unknown or still ambiguous.

        The returned list is cached and shared: treat it as read-only.
        """
        if not path_hex:
            return []
        hash_size = max(1, int(hash_size or 1))

        # Check decode cache — invalidate when contacts change, and at least
        # once a minute so new NODEINFO evidence is picked up.
        #
        # The generation must not depend on anything the rebuild itself
        # touches. It used to include the NODEINFO cache timestamp, which a
        # rebuild refreshes — so on a slow machine every rebuild invalidated
        # the cache it had just filled.
        gen = sum(
            getattr(b, '_contacts_generation', 0)
            for b in self.backends
            if b.backend_type == BackendType.MESHCORE
        )
        now = time.time()
        cache_key = (path_hex, hash_size)
        with self._lock:
            if gen != self._gen or now - self._built > 60:
                self._cache.clear()
                self._lookups.clear()
                self._gen = gen
                self._built = now
            cached = self._cache.get(cache_key)
            if cached is not None:
                return cached
            hops = self._decode(path_hex, hash_size)
            if len(self._cache) >= self.CACHE_MAX:
                self._cache.clear()
            self._cache[cache_key] = hops
            return hops

    def _decode(self, path_hex: str, hash_size: int) -> list[dict]:
        """Uncached decode.  Caller holds ``self._lock``."""

        # Build the hash → candidate-names lookup once per generation for
        # each hash_size, gated on per-node evidence so flood-only strangers
        # don't poison the buckets. One table per hash_size: a packet feed
        # mixes 1-byte target lookups with 2- and 3-byte path hashes, and a
        # single shared slot was rebuilt on every switch between them.
        built = self._lookups.get(hash_size)
        if built is None:
            built = self._build_lookup(hash_size)
            self._lookups[hash_size] = built
        lookup: dict[str, list[str]] = built[0]
        ids: dict[str, list[str]] = built[2] if len(built) > 2 else {}

        # Phase 1: basic hash lookup
        step = hash_size * 2
        raw_hashes = []
        for i in range(0, len(path_hex), step):
            raw_hashes.append(path_hex[i:i + step].lower())

        hops = []
        for h in raw_hashes:
            matches = lookup.get(h, [])
            hops.append({
                'hash': h,
                'name': matches[0] if len(matches) == 1 else (
                    ', '.join(matches[:2]) if matches else None
                ),
                'ambiguous': len(matches) > 1,
                'candidates': len(matches),
                'candidate_names': list(matches),
                'confidence': 1.0 if len(matches) == 1 else (
                    0.3 if matches else 0.0
                ),
                'observations': 0,
            })

        # Phase 2: use adjacency + geographic learning to resolve ambiguous hops
        analyzer = self.route_analyzer
        for idx, hop in enumerate(hops):
            if hop['candidates'] <= 1:
                # Unique or no match — confidence already set
                continue

            # Gather neighbor hashes
            neighbor_hashes = []
            if idx > 0:
                neighbor_hashes.append(hops[idx - 1]['hash'])
            if idx < len(hops) - 1:
                neighbor_hashes.append(hops[idx + 1]['hash'])

            if not neighbor_hashes:
                continue

            # Gather resolved neighbor names for geographic scoring.
            # Include uniquely-matched hops AND previously-resolved ambiguous
            # hops (confidence >= 0.5), so that earlier resolutions in the
            # left-to-right pass cascade forward to help later hops.
            resolved_neighbors = []
            for ni in (idx - 1, idx + 1):
                if 0 <= ni < len(hops):
                    nh = hops[ni]
                    if nh.get('name') and (
                        nh['candidates'] == 1
                        or nh.get('confidence', 0) >= 0.5
                    ):
                        resolved_neighbors.append(nh['name'])

            ranked, confidence = analyzer.resolve_ambiguous_hop_geo(
                hop['hash'],
                neighbor_hashes,
                hop['candidate_names'],
                resolved_neighbors=resolved_neighbors,
                all_hops=hops,
                backends=self.backends,
                db_handler=self.db_handler,
            )
            hop['confidence'] = confidence

            if ranked and ranked[0][1] > 0:
                best_name = ranked[0][0]
                hop['name'] = best_name
                hop['observations'] = int(ranked[0][1])
                if confidence >= 0.7:
                    hop['ambiguous'] = False

        # Attach node IDs to hops we are confident about.
        for hop in hops:
            hop['node_id'] = None
            names = hop['candidate_names']
            name = hop.get('name')
            if not name or hop['ambiguous'] or names.count(name) != 1:
                continue
            hop_ids = ids.get(hop['hash'], [])
            idx = names.index(name)
            if idx < len(hop_ids):
                hop['node_id'] = hop_ids[idx]

        return hops
