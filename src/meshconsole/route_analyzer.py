"""
MeshConsole Route Analyzer
--------------------------
Learns which nodes appear next to each other in MeshCore routes so that
ambiguous 1-byte path hashes can be resolved from context.

Author: M9WAV
License: MIT
"""

import logging
import threading
from datetime import datetime

from meshconsole.geo import GeoResolver

logger = logging.getLogger(__name__)


class RouteAnalyzer:
    """Learns which nodes commonly appear near each other in MeshCore routes.

    MeshCore path hashes are 1-byte values (first byte of each node's public
    key).  With 300+ nodes and only 256 possible hash values, collisions are
    inevitable.  This class tracks adjacency patterns — which node candidates
    appear next to which neighbors — so that ambiguous hashes can be resolved
    by context over time.

    Thread-safe: writes happen from backend packet callbacks (background
    threads), reads happen from web request threads.  An in-memory cache
    provides <1ms lookups; SQLite is used only for persistence.
    """

    # How many pending writes to batch before flushing to SQLite
    _FLUSH_THRESHOLD = 50

    def __init__(self, db_handler):
        self._db = db_handler
        self._lock = threading.Lock()

        # In-memory adjacency cache:
        # {(node_hash, neighbor_hash): {candidate_name: count}}
        self._cache: dict[tuple[str, str], dict[str, int]] = {}

        # Secondary index: hash -> set of neighbor hashes (O(1) neighbor lookup)
        self._hash_neighbors: dict[str, set[str]] = {}

        # Pre-materialized graph data (rebuilt incrementally)
        self._graph_edge_counts: dict[tuple[str, str], int] = {}
        self._graph_node_hashes: set[str] = set()
        self._graph_generation: int = 0

        # Pending writes waiting to be flushed to SQLite
        self._pending: list[tuple[str, str, str, str]] = []

        # Geographic resolver for coordinate-based disambiguation
        self._geo = GeoResolver()

        # Load existing data from database
        self._load_from_db()

    def _load_from_db(self) -> None:
        """Bootstrap the in-memory cache from the SQLite table."""
        rows = self._db.load_adjacency_all()
        for node_hash, neighbor_hash, candidate, count in rows:
            key = (node_hash, neighbor_hash)
            if key not in self._cache:
                self._cache[key] = {}
            self._cache[key][candidate] = count
            # Secondary index
            self._hash_neighbors.setdefault(node_hash, set()).add(neighbor_hash)
        # Materialize graph edge counts
        self._rebuild_graph_materialization()
        if rows:
            logger.info(f"RouteAnalyzer: loaded {len(rows)} adjacency records")

    def _rebuild_graph_materialization(self) -> None:
        """Rebuild pre-computed graph edge counts from the adjacency cache."""
        edge_counts: dict[tuple[str, str], int] = {}
        node_hashes: set[str] = set()
        for (node_hash, neighbor_hash), candidates in self._cache.items():
            total = sum(candidates.values())
            if total < 2:
                continue
            edge_key = tuple(sorted([node_hash, neighbor_hash]))
            edge_counts[edge_key] = edge_counts.get(edge_key, 0) + total
            node_hashes.add(node_hash)
            node_hashes.add(neighbor_hash)
        # Filter weak edges
        edge_counts = {k: v for k, v in edge_counts.items() if v >= 2}
        node_hashes = set()
        for a, b in edge_counts:
            node_hashes.add(a)
            node_hashes.add(b)
        self._graph_edge_counts = edge_counts
        self._graph_node_hashes = node_hashes
        self._graph_generation += 1

    def learn_route(self, hops: list[dict]) -> None:
        """Learn adjacency patterns from a decoded route.

        For each pair of adjacent hops, if at least one hop has a unique match
        (exactly 1 candidate), record the adjacency between that known node
        and all candidates of the neighboring hop.

        Args:
            hops: List of hop dicts from decode_route(), each with keys
                  'hash', 'name', 'candidates', 'candidate_names'.
        """
        if len(hops) < 2:
            return

        now = datetime.now().isoformat()
        new_observations: list[tuple[str, str, str, str]] = []

        for i in range(len(hops) - 1):
            left = hops[i]
            right = hops[i + 1]
            # A hop counts as "resolved" if uniquely matched OR
            # confidently resolved by geo/adjacency scoring (>= 0.7)
            left_resolved = (
                left['candidates'] == 1
                or (left.get('confidence', 0) >= 0.7 and left.get('name'))
            )
            right_resolved = (
                right['candidates'] == 1
                or (right.get('confidence', 0) >= 0.7 and right.get('name'))
            )

            if not left_resolved and not right_resolved:
                continue

            # If left is resolved, record adjacency for all right candidates
            if left_resolved and right.get('candidate_names'):
                known_name = (left['candidate_names'][0]
                              if left['candidates'] == 1
                              else left['name'])
                for candidate in right['candidate_names']:
                    new_observations.append(
                        (right['hash'], left['hash'], candidate, now)
                    )
                    new_observations.append(
                        (left['hash'], right['hash'], known_name, now)
                    )

            # If right is resolved, record adjacency for all left candidates
            if right_resolved and left.get('candidate_names'):
                known_name = (right['candidate_names'][0]
                              if right['candidates'] == 1
                              else right['name'])
                for candidate in left['candidate_names']:
                    new_observations.append(
                        (left['hash'], right['hash'], candidate, now)
                    )
                    new_observations.append(
                        (right['hash'], left['hash'], known_name, now)
                    )

        if not new_observations:
            return

        with self._lock:
            # Update in-memory cache + secondary index
            for node_hash, neighbor_hash, candidate, _ts in new_observations:
                key = (node_hash, neighbor_hash)
                if key not in self._cache:
                    self._cache[key] = {}
                self._cache[key][candidate] = self._cache[key].get(candidate, 0) + 1
                self._hash_neighbors.setdefault(node_hash, set()).add(neighbor_hash)

                # Incrementally update materialized edge counts
                edge_key = tuple(sorted([node_hash, neighbor_hash]))
                self._graph_edge_counts[edge_key] = self._graph_edge_counts.get(edge_key, 0) + 1
                self._graph_node_hashes.add(node_hash)
                self._graph_node_hashes.add(neighbor_hash)

            self._graph_generation += 1

            # Buffer for batch DB write
            self._pending.extend(new_observations)
            batch = self._take_pending() if len(self._pending) >= self._FLUSH_THRESHOLD else None

        # Database I/O happens outside the analyzer lock so web threads
        # resolving hops are never blocked behind a disk write.
        if batch:
            self._write_batch(batch)

    def _take_pending(self) -> list:
        """Detach the buffered observations.  Caller must hold self._lock."""
        batch = self._pending
        self._pending = []
        return batch

    def _write_batch(self, batch: list) -> None:
        try:
            self._db.batch_upsert_adjacency(batch)
        except Exception as e:
            logger.error(f"RouteAnalyzer: failed to persist {len(batch)} observations: {e}")

    def flush(self) -> None:
        """Force-flush any pending observations to SQLite.  Thread-safe."""
        with self._lock:
            batch = self._take_pending()
        if batch:
            self._write_batch(batch)

    def neighbor_hashes(self, node_hash: str) -> list[str]:
        """Hashes observed next to ``node_hash`` (thread-safe copy)."""
        with self._lock:
            return list(self._hash_neighbors.get(node_hash, ()))

    def candidate_counts(self, node_hash: str, neighbor_hash: str) -> dict[str, int]:
        """Per-candidate observation counts for one hash pair (thread-safe copy)."""
        with self._lock:
            return dict(self._cache.get((node_hash, neighbor_hash), {}))

    def resolve_ambiguous_hop(
        self,
        hop_hash: str,
        neighbor_hashes: list[str],
        candidates: list[str],
    ) -> list[tuple[str, float]]:
        """Rank candidates for an ambiguous hop based on adjacency history.

        Args:
            hop_hash: The 1-byte hex hash of the ambiguous hop.
            neighbor_hashes: Hashes of the left and/or right neighbors in the route.
            candidates: List of candidate node names for this hash.

        Returns:
            List of (candidate_name, score) sorted by score descending.
            Score is the sum of adjacency counts across all neighbor matches.
        """
        if not candidates or not neighbor_hashes:
            return [(c, 0.0) for c in candidates]

        scores: dict[str, float] = {c: 0.0 for c in candidates}

        with self._lock:
            for nh in neighbor_hashes:
                key = (hop_hash, nh)
                adj = self._cache.get(key, {})
                for candidate in candidates:
                    if candidate in adj:
                        scores[candidate] += adj[candidate]

        ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        return ranked

    def compute_confidence(
        self,
        num_candidates: int,
        ranked_scores: list[tuple[str, float]],
    ) -> float:
        """Compute a confidence score (0.0-1.0) for a hop resolution.

        Args:
            num_candidates: Total number of candidate nodes for this hash.
            ranked_scores: Output from resolve_ambiguous_hop().

        Returns:
            Confidence between 0.0 and 1.0.
        """
        if num_candidates == 0:
            return 0.0
        if num_candidates == 1:
            return 1.0

        if not ranked_scores:
            return 0.3

        top_score = ranked_scores[0][1]
        if top_score == 0:
            # No adjacency data at all
            return 0.3

        # If there's a clear winner, confidence is higher
        if len(ranked_scores) >= 2:
            second_score = ranked_scores[1][1]
            if second_score == 0:
                # Only one candidate has any evidence
                # Confidence grows with observation count but caps at 0.95
                return min(0.95, 0.7 + 0.05 * min(top_score, 5))
            else:
                # Both have evidence — confidence based on how dominant the leader is
                ratio = top_score / (top_score + second_score)
                # ratio of 1.0 -> conf 0.9, ratio of 0.5 -> conf 0.5
                return max(0.3, min(0.9, ratio))
        else:
            # Only one candidate
            return min(0.95, 0.7 + 0.05 * min(top_score, 5))

    @property
    def total_observations(self) -> int:
        """Total adjacency observations in the cache."""
        with self._lock:
            return sum(
                sum(candidates.values())
                for candidates in self._cache.values()
            )

    # ── Geo-enhanced resolution ────────────────────────────────

    @property
    def geo_resolver(self) -> GeoResolver:
        return self._geo

    def resolve_ambiguous_hop_geo(
        self,
        hop_hash: str,
        neighbor_hashes: list[str],
        candidates: list[str],
        resolved_neighbors: list[str],
        all_hops: list[dict] | None = None,
        backends: list | None = None,
        db_handler=None,
    ) -> tuple[list[tuple[str, float]], float]:
        """Resolve with adjacency first, geographic fallback for ties.

        Returns (ranked_list, confidence) where ranked_list is
        [(name, score), ...] sorted by score descending.
        """
        # Step 1: adjacency scoring
        adj_ranked = self.resolve_ambiguous_hop(hop_hash, neighbor_hashes, candidates)
        adj_conf = self.compute_confidence(len(candidates), adj_ranked)

        if adj_conf >= 0.7:
            return adj_ranked, adj_conf

        # Step 2: geographic fallback for tied / inconclusive adjacency
        if backends and db_handler:
            self._geo._ensure_fresh(backends, db_handler)

        if self._geo.coord_count == 0:
            return adj_ranked, adj_conf

        geo_results = self._geo.score_candidates(
            candidates, resolved_neighbors, all_hops
        )

        if not geo_results or geo_results[0][2] == 0.0:
            return adj_ranked, adj_conf

        # Step 3: geo winner beats tied adjacency
        geo_best = geo_results[0][0]
        geo_conf = geo_results[0][2]

        if geo_conf > adj_conf:
            max_adj = max((s for _, s in adj_ranked), default=1.0)
            final = [(geo_best, max_adj + 1.0)]
            for name, score in adj_ranked:
                if name != geo_best:
                    final.append((name, score))
            return final, geo_conf

        return adj_ranked, adj_conf
