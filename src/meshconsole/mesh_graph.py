"""
MeshConsole Mesh Graph
----------------------
Builds the nodes + links structure for the D3 topology view from the
RouteAnalyzer adjacency cache.  ``host`` is the orchestrator (duck-typed:
``backends``, ``db_handler``, ``route_analyzer``, ``latest_packets``,
``latest_packets_lock``, ``_get_nodeinfo_entries()``).

Author: M9WAV
License: MIT
"""

import json
import logging
from datetime import datetime, timedelta

from meshconsole.backend.base import contacts_snapshot
from meshconsole.database import decode_raw_packet
from meshconsole.models import BackendType

logger = logging.getLogger(__name__)


def build_device_edge_counts(host, device_ids: list[str], days: int = 30) -> tuple[dict, set]:
    """Build edge counts from packets belonging to specific devices.

    Scans the packets table for MeshCore packets with path data from the
    given devices and extracts hash-pair edges.  Returns the same format
    as RouteAnalyzer's materialized graph data.

    Bounded to the last ``days`` days: an unbounded scan of a device's whole
    history held the database lock for seconds on a large database.
    """
    placeholders = ','.join('?' * len(device_ids))
    cutoff = (datetime.now() - timedelta(days=days)).isoformat()
    sql = (f"SELECT raw_packet FROM packets "
           f"WHERE device_id IN ({placeholders}) AND backend='meshcore' "
           f"AND timestamp >= ?")
    params = [*device_ids, cutoff]
    db = host.db_handler
    # Read through the read-only pool, not the writer cursor+lock: this query
    # (open to anonymous visitors on the topology view) pulls 30 days of blobs
    # and would otherwise block packet ingest for the whole read.
    reader = getattr(db, '_reader', None)
    try:
        if reader:
            with reader() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
        else:
            with db.lock:
                db.cursor.execute(sql, params)
                rows = db.cursor.fetchall()
    except Exception as e:
        logger.debug(f"device edge count query failed: {e}")
        return {}, set()

    edge_counts: dict[tuple[str, str], int] = {}
    node_hashes: set[str] = set()
    for (raw_json,) in rows:
        try:
            raw = decode_raw_packet(raw_json)
            if not isinstance(raw, dict):
                continue
            path = raw.get('path', '')
            if not path or len(path) < 4:
                continue
            hashes = [path[i:i + 2].lower() for i in range(0, len(path), 2)]
            for i in range(len(hashes) - 1):
                edge_key = tuple(sorted([hashes[i], hashes[i + 1]]))
                edge_counts[edge_key] = edge_counts.get(edge_key, 0) + 1
            for h in hashes:
                node_hashes.add(h)
        except (json.JSONDecodeError, TypeError, AttributeError):
            pass

    # Filter weak edges (same threshold as RouteAnalyzer)
    edge_counts = {k: v for k, v in edge_counts.items() if v >= 2}
    node_hashes = set()
    for a, b in edge_counts:
        node_hashes.add(a)
        node_hashes.add(b)
    return edge_counts, node_hashes


def recent_edge_counts(host, since: str) -> tuple[dict, set]:
    """Like the RouteAnalyzer's own edge counts, from the pairs of hop hashes
    seen next to each other since ``since`` only."""
    edge_counts: dict[tuple[str, str], int] = {}
    for node_hash, neighbor_hash, total in host.db_handler.load_adjacency_since(since):
        if not total or total < 2:
            continue
        edge_key = tuple(sorted([node_hash, neighbor_hash]))
        edge_counts[edge_key] = edge_counts.get(edge_key, 0) + total
    node_hashes = set()
    for a, b in edge_counts:
        node_hashes.add(a)
        node_hashes.add(b)
    return edge_counts, node_hashes


def build_mesh_graph(host, max_nodes: int = 0, device_ids: list[str] | None = None,
                     focus_node: str | None = None, max_hops: int = 2) -> dict:
    """Return graph data for D3.js force-directed visualization.

    Reads from the RouteAnalyzer's adjacency cache and the node hash
    lookup to produce a nodes + links structure suitable for D3.

    Only includes nodes/edges with observation count >= 2 to reduce noise.

    Where the host keeps a period (``current_floor`` and ``is_current_key``),
    a node neither heard nor seen relaying within it is not a candidate for
    any hash, and a link not seen within it is not drawn.

    Returns:
        {
            "nodes": [{"id": "c6", "name": "...", "connections": N, "confidence": F}],
            "links": [{"source": "c6", "target": "57", "count": N}]
        }
    """
    analyzer = host.route_analyzer
    floor_of = getattr(host, 'current_floor', None)
    floor = floor_of() if callable(floor_of) else ''
    is_current = getattr(host, 'is_current_key', None) if floor else None
    if not callable(is_current):
        is_current = lambda key: True

    # Build hash-to-name and hash-to-pubkey lookups from live contacts + DB
    hash_to_names: dict[str, list[str]] = {}
    hash_to_pubkeys: dict[str, list[str]] = {}
    seen_keys: set[str] = set()

    # Source 1: live MeshCore contacts (filtered by device_ids if specified)
    for backend in host.backends:
        if backend.backend_type == BackendType.MESHCORE:
            if device_ids and backend.device_id not in device_ids:
                continue
            for prefix, contact in contacts_snapshot(backend):
                full_key = contact.get('_full_pub_key', '') or contact.get('public_key', '')
                if full_key and len(full_key) >= 2:
                    seen_keys.add(full_key.lower())
                    if not is_current(full_key[:12].lower()):
                        continue
                    h = full_key[:2].lower()
                    name = contact.get('adv_name', '') or prefix
                    hash_to_names.setdefault(h, []).append(name)
                    hash_to_pubkeys.setdefault(h, []).append(full_key[:12])

    # Source 2: historical NODEINFO packets (fills gaps after restart) — pre-parsed cache
    for entry in host._get_nodeinfo_entries():
        full_key = entry['full_key']
        if full_key.lower() in seen_keys:
            continue
        if len(full_key) >= 2:
            seen_keys.add(full_key.lower())
            if not is_current(full_key[:12].lower()):
                continue
            h = full_key[:2].lower()
            hash_to_names.setdefault(h, []).append(entry['name'])
            hash_to_pubkeys.setdefault(h, []).append(full_key[:12])

    # Use device-specific edge counts when filtering, otherwise shared data
    if device_ids:
        edge_counts, node_hashes = build_device_edge_counts(host, device_ids)
    elif floor:
        edge_counts, node_hashes = recent_edge_counts(host, floor)
    else:
        with analyzer._lock:
            edge_counts = dict(analyzer._graph_edge_counts)
            node_hashes = set(analyzer._graph_node_hashes)

    # Neighbourhood mode: BFS from focus node, keep only nearby hashes
    hop_distances: dict[str, int] | None = None
    focus_hash: str | None = None
    if focus_node:
        # Resolve focus_node to a 1-byte hash
        focus_hash = None
        fn = focus_node.strip().lower()
        if fn.startswith('h:') and len(fn) == 4:
            focus_hash = fn[2:]
        elif len(fn) == 2 and all(c in '0123456789abcdef' for c in fn):
            focus_hash = fn
        elif len(fn) >= 12 and all(c in '0123456789abcdef' for c in fn[:12]):
            focus_hash = fn[:2]
        else:
            # Try name match (case-insensitive)
            for h, names in hash_to_names.items():
                if any(n.lower() == fn for n in names):
                    focus_hash = h
                    break

        if focus_hash and focus_hash in node_hashes:
            # Build adjacency from edge_counts with per-node neighbour cap
            # to prevent hash-collision explosion (top 4 strongest per hash)
            adj: dict[str, list[str]] = {}
            for (a, b), cnt in sorted(edge_counts.items(), key=lambda x: -x[1]):
                adj.setdefault(a, [])
                adj.setdefault(b, [])
                if len(adj[a]) < 4:
                    adj[a].append(b)
                if len(adj[b]) < 4:
                    adj[b].append(a)

            visited = {focus_hash: 0}
            frontier = {focus_hash}
            for hop_level in range(1, max_hops + 1):
                next_frontier = set()
                for h in frontier:
                    for nbr in adj.get(h, []):
                        if nbr not in visited:
                            visited[nbr] = hop_level
                            next_frontier.add(nbr)
                frontier = next_frontier
                if not frontier:
                    break
            node_hashes = set(visited.keys())
            edge_counts = {k: v for k, v in edge_counts.items()
                           if k[0] in node_hashes and k[1] in node_hashes}
            hop_distances = visited

    # Expand hashes into individual nodes using pubkey prefixes
    # Each real node gets its own graph entry with a unique ID (pubkey prefix)
    nodes = []
    node_ids = set()
    hash_to_node_ids: dict[str, list[str]] = {}  # hash -> list of graph node IDs

    # Ensure GeoResolver has fresh coordinates
    analyzer._geo._ensure_fresh(host.backends, host.db_handler)

    for h in sorted(node_hashes):
        pubkeys = hash_to_pubkeys.get(h, [])
        names = hash_to_names.get(h, [])
        if len(pubkeys) == 0:
            # Unknown hash — create a single node with hash as ID
            nid = f"h:{h}"
            nodes.append({
                'id': nid, 'hash': h, 'name': h,
                'confidence': 0.0, 'candidates': 0, 'pubkeys': [],
            })
            node_ids.add(nid)
            hash_to_node_ids.setdefault(h, []).append(nid)
        elif len(pubkeys) == 1:
            nid = pubkeys[0].lower()
            if nid not in node_ids:
                nodes.append({
                    'id': nid, 'hash': h, 'name': names[0],
                    'confidence': 1.0, 'candidates': 1, 'pubkeys': [pubkeys[0]],
                })
                node_ids.add(nid)
                hash_to_node_ids.setdefault(h, []).append(nid)
        else:
            # Ambiguous hash — use GeoResolver to rank candidates
            # Gather neighbor names from adjacency cache
            neighbor_names = []
            for nbr in analyzer.neighbor_hashes(h):
                # Find resolved neighbor name (unique hash)
                nbr_names = hash_to_names.get(nbr, [])
                if len(nbr_names) == 1:
                    neighbor_names.append(nbr_names[0])

            geo_results = analyzer._geo.score_candidates(
                names, neighbor_names
            )
            # Build a geo-confidence lookup
            geo_conf = {r[0]: r[2] for r in geo_results}
            geo_best = geo_results[0][0] if geo_results and geo_results[0][2] > 0 else None

            for pk, name in zip(pubkeys, names):
                nid = pk.lower()
                if nid not in node_ids:
                    conf = geo_conf.get(name, 0.0)
                    if conf == 0.0:
                        conf = max(0.3, min(0.85, 1.0 / len(pubkeys)))
                    nodes.append({
                        'id': nid, 'hash': h, 'name': name,
                        'confidence': round(conf, 2),
                        'candidates': len(pubkeys), 'pubkeys': [pk],
                    })
                    node_ids.add(nid)
                    hash_to_node_ids.setdefault(h, []).append(nid)

    # Build links: expand hash-level edges into node-level edges.
    # When a hash has a confident geo-resolved winner, only that
    # node gets the edges — low-confidence candidates are excluded
    # so they don't cluster near nodes they aren't actually next to.
    node_conf = {n['id']: n.get('confidence', 0) for n in nodes}

    # Build nid->name lookup for _pick_representatives
    nid_to_name = {n['id']: n['name'] for n in nodes}

    def _pick_representatives(nids, near_coords=None):
        """From a set of node IDs sharing a hash, return the best
        candidate to receive edges.  Uses confidence first, then
        geo proximity as tiebreaker.

        Args:
            nids: list of candidate node IDs
            near_coords: optional (lat, lon) reference point — when set,
                geography is the PRIMARY signal (overrides confidence),
                because we know exactly where the local node is.
        """
        if len(nids) <= 1:
            return nids

        # When we have a known reference point (local node), geography
        # is the best signal — a 0.7 confidence node 500km away is less
        # likely our neighbor than a 0.3 confidence node 5km away.
        if near_coords and analyzer._geo.coord_count > 0:
            best_nid = None
            best_dist = float('inf')
            for nid in nids:
                name = nid_to_name.get(nid, '')
                c = analyzer._geo.get_coords(name)
                if not c:
                    continue
                d = analyzer._geo._haversine(near_coords[0], near_coords[1], c[0], c[1])
                if d < best_dist:
                    best_dist = d
                    best_nid = nid
            if best_nid:
                return [best_nid]

        # No reference point — use confidence, then neighbor-geo tiebreak
        high = [nid for nid in nids if node_conf.get(nid, 0) >= 0.7]
        if high:
            return high

        # Tiebreak: pick candidate geographically closest to resolved neighbors
        sample_hash = next((n['hash'] for n in nodes if n['id'] == nids[0]), None)
        if sample_hash and analyzer._geo.coord_count > 0:
            nbr_coords = []
            # Use secondary index for O(K) neighbor lookup instead of full cache scan
            for nbr in analyzer.neighbor_hashes(sample_hash):
                nbr_names = hash_to_names.get(nbr, [])
                if len(nbr_names) == 1:
                    c = analyzer._geo.get_coords(nbr_names[0])
                    if c:
                        nbr_coords.append(c)
            if nbr_coords:
                best_nid = None
                best_dist = float('inf')
                for nid in nids:
                    name = nid_to_name.get(nid, '')
                    c = analyzer._geo.get_coords(name)
                    if not c:
                        continue
                    avg = sum(analyzer._geo._haversine(c[0], c[1], nc[0], nc[1])
                              for nc in nbr_coords) / len(nbr_coords)
                    if avg < best_dist:
                        best_dist = avg
                        best_nid = nid
                if best_nid:
                    return [best_nid]
        best = max(nids, key=lambda nid: node_conf.get(nid, 0))
        return [best]

    # Build links using candidate-level adjacency scores instead of raw
    # hash-level edges.  For each hash pair (a, b), the RouteAnalyzer's
    # cache has per-candidate observation counts.  We use the winning
    # candidate for each side (the one with the most observations for
    # this specific neighbor hash) to build accurate node-to-node edges.
    links = []
    link_set = set()

    # Targeted candidate lookups: only fetch adjacency scores for edges
    # we actually need (O(edges) not O(44k full cache))
    candidate_wins: dict[tuple[str, str], dict[str, int]] = {}
    with analyzer._lock:
        for (ha, hb) in edge_counts:
            key_ab = (ha, hb)
            key_ba = (hb, ha)
            if key_ab in analyzer._cache:
                candidate_wins[key_ab] = dict(analyzer._cache[key_ab])
            if key_ba in analyzer._cache:
                candidate_wins[key_ba] = dict(analyzer._cache[key_ba])

    # Reverse map: candidate name -> node ID (pubkey prefix) in the graph
    name_to_nid: dict[str, str] = {}
    for n in nodes:
        if n['name'] and n['name'] != n['id']:
            name_to_nid[n['name']] = n['id']

    for (ha, hb), count in sorted(edge_counts.items(), key=lambda x: -x[1]):
        a_candidates = candidate_wins.get((ha, hb), {})
        b_candidates = candidate_wins.get((hb, ha), {})

        # Pick the top candidate that exists in our graph
        def _best_candidate(cands, hash_key):
            for cand_name, cand_cnt in sorted(cands.items(), key=lambda x: -x[1]):
                nid = name_to_nid.get(cand_name)
                if nid and nid in node_ids:
                    return nid, cand_cnt
            # Fallback: use _pick_representatives
            reps = _pick_representatives(hash_to_node_ids.get(hash_key, []))
            return (reps[0] if reps else None), count

        a_id, a_cnt = _best_candidate(a_candidates, ha)
        b_id, b_cnt = _best_candidate(b_candidates, hb)

        if a_id and b_id and a_id != b_id:
            link_key = tuple(sorted([a_id, b_id]))
            if link_key not in link_set:
                link_set.add(link_key)
                # Use the smaller side's count as the edge weight
                # (represents the bottleneck of the connection)
                edge_count = min(a_cnt, b_cnt) if isinstance(a_cnt, int) and isinstance(b_cnt, int) else count
                links.append({'source': a_id, 'target': b_id, 'count': edge_count})

    # Count connections per node using pre-computed dict
    def _count_connections(nodes, links):
        counts = {}
        for l in links:
            counts[l['source']] = counts.get(l['source'], 0) + 1
            counts[l['target']] = counts.get(l['target'], 0) + 1
        for n in nodes:
            n['connections'] = counts.get(n['id'], 0)

    _count_connections(nodes, links)

    # Boost confidence for ambiguous nodes that were actively selected
    # as link endpoints.  The link-building logic already used adjacency
    # scores and geo to pick the best candidate per hash — if a node has
    # connections, it was chosen over its competitors, so its displayed
    # confidence should reflect that rather than the raw 1/N hash fallback.
    for n in nodes:
        if n.get('candidates', 0) > 1 and n.get('connections', 0) > 0:
            conns = n['connections']
            # Scale: 1 connection → 0.75, 3+ → 0.85 (cap)
            boosted = min(0.85, 0.7 + 0.05 * min(conns, 3))
            if boosted > n.get('confidence', 0):
                n['confidence'] = round(boosted, 2)

    # Neighbourhood cleanup: remove unconnected ghost candidates.
    # In neighbourhood mode, each hash expands to all its candidates but
    # only the winner gets links.  Strip the rest to keep the graph clean.
    # Only preserve the actual focus node, not all candidates sharing its hash.
    if focus_node and hop_distances:
        # Resolve which specific node ID is the focus
        fn_lower = focus_node.strip().lower()
        if len(fn_lower) >= 12 and all(c in '0123456789abcdef' for c in fn_lower[:12]):
            focus_keep = {fn_lower[:12]}
        else:
            focus_keep = set(hash_to_node_ids.get(focus_hash, []))
        connected_ids = set()
        for l in links:
            connected_ids.add(l['source'])
            connected_ids.add(l['target'])
        nodes = [n for n in nodes if n['id'] in connected_ids or n['id'] in focus_keep]
        node_ids = {n['id'] for n in nodes}

    # Add local node(s) — connected to their nearest repeaters
    # Build per-device last_hop_counts so devices on different frequencies
    # don't get phantom cross-links
    per_device_hops: dict[str, dict[str, int]] = {}
    with host.latest_packets_lock:
        for pkt in host.latest_packets:
            if pkt.get('backend') == 'meshcore':
                raw = pkt.get('raw_packet', {})
                path = raw.get('path', '') if isinstance(raw, dict) else ''
                did = pkt.get('device_id', '')
                if path and len(path) >= 4 and did:
                    last_hash = path[-2:].lower()
                    per_device_hops.setdefault(did, {})
                    per_device_hops[did][last_hash] = per_device_hops[did].get(last_hash, 0) + 1

    for backend in host.backends:
        if backend.backend_type == BackendType.MESHCORE:
            if device_ids and backend.device_id not in device_ids:
                continue
            local_key = getattr(backend, '_local_pub_key', '') or ''
            local_name = getattr(backend, '_device_name', '') or 'Local'
            if local_key and len(local_key) >= 12:
                local_id = local_key[:12].lower()
                if local_id not in node_ids:
                    nodes.append({
                        'id': local_id, 'hash': local_key[:2].lower(),
                        'name': local_name, 'confidence': 1.0,
                        'candidates': 1, 'pubkeys': [local_id],
                        'is_local': True, 'connections': 0,
                    })
                    node_ids.add(local_id)
                else:
                    for n in nodes:
                        if n['id'] == local_id:
                            n['is_local'] = True
                            n['name'] = local_name
                            break

                # Connect to nearest repeaters — only from THIS device's packets
                # Use local node's coordinates to pick geo-nearest candidate
                # from ALL known candidates, not just the filtered graph set.
                local_coords = analyzer._geo.get_coords(local_name) if analyzer._geo.coord_count > 0 else None
                device_hops = per_device_hops.get(backend.device_id, {})
                top_neighbors = sorted(device_hops.items(), key=lambda x: -x[1])[:5]
                for neighbor_hash, count in top_neighbors:
                    # Build full candidate list from hash_to_pubkeys (not the filtered graph)
                    full_pks = hash_to_pubkeys.get(neighbor_hash, [])
                    full_names = hash_to_names.get(neighbor_hash, [])

                    # Pick the geo-nearest candidate to our local node
                    best_nid = None
                    best_dist = float('inf')
                    if local_coords and len(full_pks) > 1:
                        for i, pk in enumerate(full_pks):
                            nid = pk.lower()
                            name = full_names[i] if i < len(full_names) else ''
                            c = analyzer._geo.get_coords(name)
                            if c:
                                d = analyzer._geo._haversine(
                                    local_coords[0], local_coords[1], c[0], c[1])
                                if d < best_dist:
                                    best_dist = d
                                    best_nid = nid
                    # Skip if nearest GPS candidate is >150km — likely a collision
                    if best_nid and best_dist > 150:
                        best_nid = None

                    # Second chance: check non-GPS candidates that are anchored
                    # as local by strong adjacency to verified-local nodes
                    if not best_nid and local_coords and len(full_pks) > 1:
                        # Hashes of nodes confirmed within 150km of local
                        local_hashes = set()
                        for l in links:
                            for lid in (l['source'], l['target']):
                                ln = next((n for n in nodes if n['id'] == lid and n.get('is_local')), None)
                                if ln:
                                    local_hashes.add(ln.get('hash', ''))
                        # Also include hashes of 1st-hop neighbors already accepted
                        for l in links:
                            if l['source'] == local_id or l['target'] == local_id:
                                nbr = l['target'] if l['source'] == local_id else l['source']
                                nbr_n = next((n for n in nodes if n['id'] == nbr), None)
                                if nbr_n:
                                    local_hashes.add(nbr_n.get('hash', ''))

                        for i, pk in enumerate(full_pks):
                            nid = pk.lower()
                            name = full_names[i] if i < len(full_names) else ''
                            # Skip candidates we already checked (have GPS)
                            if analyzer._geo.get_coords(name):
                                continue
                            # Check if this candidate co-occurs with local hashes
                            co_count = 0
                            for lh in local_hashes:
                                cands = analyzer.candidate_counts(neighbor_hash, lh)
                                co_count += cands.get(name, 0)
                            if co_count >= 3:
                                best_nid = nid
                                break

                    if not best_nid and full_pks:
                        if len(full_pks) == 1:
                            nid = full_pks[0].lower()
                            name = full_names[0] if full_names else ''
                            c = analyzer._geo.get_coords(name) if local_coords else None
                            if c and analyzer._geo._haversine(
                                    local_coords[0], local_coords[1], c[0], c[1]) > 150:
                                continue
                            best_nid = nid
                        elif not local_coords:
                            graph_nids = hash_to_node_ids.get(neighbor_hash, [])
                            best_nid = graph_nids[0] if graph_nids else full_pks[0].lower()

                    if best_nid and best_nid != local_id:
                        # Ensure node exists in graph (add if missing)
                        if best_nid not in node_ids:
                            idx = next((i for i, pk in enumerate(full_pks)
                                        if pk.lower() == best_nid), 0)
                            name = full_names[idx] if idx < len(full_names) else best_nid
                            nodes.append({
                                'id': best_nid, 'hash': neighbor_hash,
                                'name': name, 'confidence': 0.5,
                                'candidates': len(full_pks),
                                'pubkeys': [best_nid], 'connections': 0,
                            })
                            node_ids.add(best_nid)
                        lk = tuple(sorted([local_id, best_nid]))
                        if lk not in link_set:
                            link_set.add(lk)
                            links.append({'source': local_id, 'target': best_nid, 'count': count})

    # Remove implausible local connections: if a link touches a local
    # node and the other end is >150km away, it's a hash collision artifact.
    local_id_set = {n['id'] for n in nodes if n.get('is_local')}
    if local_id_set and analyzer._geo.coord_count > 0:
        local_coord_map = {}
        for n in nodes:
            if n.get('is_local'):
                c = analyzer._geo.get_coords(n['name'])
                if c:
                    local_coord_map[n['id']] = c

        if local_coord_map:
            filtered_links = []
            for l in links:
                s, t = l['source'], l['target']
                drop = False
                if s in local_coord_map:
                    tc = analyzer._geo.get_coords(
                        next((n['name'] for n in nodes if n['id'] == t), ''))
                    if tc and analyzer._geo._haversine(
                            local_coord_map[s][0], local_coord_map[s][1],
                            tc[0], tc[1]) > 150:
                        drop = True
                elif t in local_coord_map:
                    sc = analyzer._geo.get_coords(
                        next((n['name'] for n in nodes if n['id'] == s), ''))
                    if sc and analyzer._geo._haversine(
                            local_coord_map[t][0], local_coord_map[t][1],
                            sc[0], sc[1]) > 150:
                        drop = True
                if not drop:
                    filtered_links.append(l)
            links = filtered_links

    # Recount connections
    _count_connections(nodes, links)

    total_nodes = len(nodes)
    total_links = len(links)

    # ── Server-side filtering for performance ──
    if max_nodes > 0 and len(nodes) > max_nodes and not focus_node:
        # Always keep: local nodes + direct neighbors + their direct
        # connections (2nd hop) so the path into the main mesh is preserved.
        keep_ids: set[str] = set()
        local_ids = {n['id'] for n in nodes if n.get('is_local')}
        keep_ids.update(local_ids)
        # 1st hop: direct neighbors of local nodes
        hop1 = set()
        for l in links:
            if l['source'] in local_ids:
                hop1.add(l['target'])
            if l['target'] in local_ids:
                hop1.add(l['source'])
        keep_ids.update(hop1)
        # 2nd hop: top 3 strongest connections per hop-1 node only
        # — keeps gateway nodes like Exmouth~West without cascading
        hop1_nbrs: dict[str, list] = {nid: [] for nid in hop1}
        for l in links:
            if l['source'] in hop1 and l['target'] not in keep_ids:
                hop1_nbrs[l['source']].append((l['target'], l['count']))
            if l['target'] in hop1 and l['source'] not in keep_ids:
                hop1_nbrs[l['target']].append((l['source'], l['count']))
        for nid in hop1:
            top = sorted(hop1_nbrs[nid], key=lambda x: -x[1])[:3]
            for nbr_id, _ in top:
                keep_ids.add(nbr_id)

        # Fill remaining slots by importance
        remaining = max_nodes - len(keep_ids)
        if remaining > 0:
            scored = sorted(
                (n for n in nodes if n['id'] not in keep_ids and n['connections'] > 0),
                key=lambda n: n['connections'] * (1 + n.get('confidence', 0)),
                reverse=True,
            )
            for n in scored[:remaining]:
                keep_ids.add(n['id'])

        nodes = [n for n in nodes if n['id'] in keep_ids]
        links = [l for l in links if l['source'] in keep_ids and l['target'] in keep_ids]

        # Recount after filtering
        _count_connections(nodes, links)

    # Cap links for D3 performance: keep top 4 strongest per node, max 300 total.
    # Always preserve local node links and bridge links to maintain connectivity.
    if len(links) > 300 and not focus_node:
        local_node_ids = {n['id'] for n in nodes if n.get('is_local')}
        # Identify links that touch local nodes or their direct neighbors
        local_nbrs = set()
        for l in links:
            if l['source'] in local_node_ids:
                local_nbrs.add(l['target'])
            elif l['target'] in local_node_ids:
                local_nbrs.add(l['source'])
        protected_ids = local_node_ids | local_nbrs

        # Split into protected (always keep) and cappable
        protected = [l for l in links
                     if l['source'] in protected_ids or l['target'] in protected_ids]
        cappable = [l for l in links
                    if l['source'] not in protected_ids and l['target'] not in protected_ids]
        cappable.sort(key=lambda l: l['count'], reverse=True)

        budget = 300 - len(protected)
        kept = []
        per_node = {}
        for l in cappable:
            sc = per_node.get(l['source'], 0)
            tc = per_node.get(l['target'], 0)
            if sc < 4 or tc < 4:
                kept.append(l)
                per_node[l['source']] = sc + 1
                per_node[l['target']] = tc + 1
                if len(kept) >= budget:
                    break
        links = protected + kept
        _count_connections(nodes, links)

    result = {
        'nodes': nodes,
        'links': links,
        'total_nodes': total_nodes,
        'total_links': total_links,
    }
    if hop_distances:
        # Resolve the actual focus node ID (not all candidates on the same hash)
        fn_lower = focus_node.strip().lower() if focus_node else ''
        if len(fn_lower) >= 12 and all(c in '0123456789abcdef' for c in fn_lower[:12]):
            actual_focus_id = fn_lower[:12]
        else:
            focus_nids = hash_to_node_ids.get(focus_hash, [])
            actual_focus_id = focus_nids[0] if focus_nids else None

        node_hop_map = {}
        for n in nodes:
            if n['id'] == actual_focus_id:
                node_hop_map[n['id']] = 0  # only the actual clicked node is hop 0
            else:
                dist = hop_distances.get(n.get('hash', ''), -1)
                # Other nodes sharing the focus hash get hop 1, not hop 0
                node_hop_map[n['id']] = max(dist, 1) if dist == 0 else dist
        result['hop_distances'] = node_hop_map
        result['focus_hash'] = focus_hash
        result['focus_node_id'] = actual_focus_id
    return result
