"""
MeshConsole Geo Resolver
------------------------
Coordinate-based disambiguation of MeshCore path-hash collisions.

Author: M9WAV
License: MIT
"""

import logging
import math
import threading
import time

from meshconsole.backend.base import contacts_snapshot
from meshconsole.models import BackendType

logger = logging.getLogger(__name__)


class GeoResolver:
    """Geographic disambiguation for 1-byte MeshCore path hash collisions.

    Uses node coordinates from live MeshCore contacts and historical
    NODEINFO packets to score candidates based on proximity to resolved
    neighbors.  Three-phase scoring with increasing cost and decreasing
    confidence thresholds:

      Phase 1 — Regional clustering (avg distance to all neighbors)
      Phase 2 — Nearest-k neighbours + different-closest check
      Phase 3 — Route coherence (total route distance with substitution)

    Thread-safe.  Coordinate cache refreshes on a 5-minute TTL.
    """

    _COORD_TTL = 300  # seconds

    def __init__(self):
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._coords: dict[str, tuple[float, float]] = {}
        self._last_refresh: float = 0.0

    # ── Haversine ──────────────────────────────────────────────

    @staticmethod
    def _haversine(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
        """Great-circle distance in km between two (lat, lon) points."""
        R = 6371.0
        dlat = math.radians(lat2 - lat1)
        dlon = math.radians(lon2 - lon1)
        a = (math.sin(dlat / 2) ** 2
             + math.cos(math.radians(lat1))
             * math.cos(math.radians(lat2))
             * math.sin(dlon / 2) ** 2)
        a = min(1.0, max(0.0, a))      # rounding can take it just past 1 near antipodes
        return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    # ── Coordinate cache ───────────────────────────────────────

    # Two places this far apart claiming the same channel/node name are treated
    # as a conflict: names are not keys, and an advert can carry any name, so a
    # spoofed position under a real node's name must not quietly move it.  A
    # conflicted name is trusted for neither place (used only to disambiguate
    # repeaters, so dropping it loses a hint, never corrupts a position).
    CONFLICT_KM = 50.0

    def refresh_coords(self, backends: list, db_handler) -> None:
        """Rebuild the name → (lat, lon) cache from live contacts + DB."""
        seen: dict[str, tuple[float, float]] = {}
        conflicted: set[str] = set()

        def consider(name: str, lat, lon) -> None:
            if not name:
                return
            try:
                lat_f, lon_f = float(lat), float(lon)
            except (ValueError, TypeError):
                return
            if not (abs(lat_f) <= 90 and abs(lon_f) <= 180 and abs(lat_f) > 0.01):
                return
            prev = seen.get(name)
            if prev is None:
                seen[name] = (lat_f, lon_f)
            elif name not in conflicted and self._haversine(prev[0], prev[1], lat_f, lon_f) > self.CONFLICT_KM:
                conflicted.add(name)      # the same name, two far-apart places: trust neither

        # Source 1: live MeshCore contacts
        for b in backends:
            if b.backend_type == BackendType.MESHCORE:
                for _prefix, contact in contacts_snapshot(b):
                    consider(contact.get('adv_name', ''), contact.get('adv_lat'), contact.get('adv_lon'))

        # Source 2: last known position per node (fallback). Read from the
        # nodes_live summary table — one small row per node — rather than
        # pulling every historical NODEINFO packet out of the packets table.
        try:
            rows = db_handler.fetch_nodes_live(backend='meshcore')
        except Exception:
            rows = []
        rows.sort(key=lambda r: r.get('last_seen') or '', reverse=True)

        for r in rows:
            name = r.get('name') or ''
            if not name or not r.get('has_gps'):
                continue
            # Fed through consider() even when a contact already placed this
            # name, so a stored position that disagrees with a (possibly spoofed)
            # contact one is caught as a conflict, not silently skipped.  The
            # contact's coordinates still win when the two agree.
            consider(name, r.get('lat'), r.get('lon'))

        new_coords = {n: c for n, c in seen.items() if n not in conflicted}
        with self._lock:
            self._coords = new_coords
            self._last_refresh = time.time()

        if conflicted:
            logger.debug(f"GeoResolver: {len(conflicted)} name(s) claimed from far-apart places, dropped")
        logger.debug(f"GeoResolver: refreshed {len(new_coords)} coordinate entries")

    def _ensure_fresh(self, backends: list, db_handler) -> None:
        """Refresh if stale.  Single-flight: concurrent callers that find the
        cache stale do not all rebuild it; late-comers use the old snapshot."""
        if time.time() - self._last_refresh <= self._COORD_TTL:
            return
        if not self._refresh_lock.acquire(blocking=False):
            return
        try:
            if time.time() - self._last_refresh > self._COORD_TTL:
                self.refresh_coords(backends, db_handler)
        finally:
            self._refresh_lock.release()

    @property
    def coord_count(self) -> int:
        with self._lock:
            return len(self._coords)

    def get_coords(self, name: str):
        with self._lock:
            return self._coords.get(name)

    # ── Scoring ────────────────────────────────────────────────

    def score_candidates(
        self,
        candidates: list[str],
        resolved_neighbors: list[str],
        all_hops: list[dict] | None = None,
    ) -> list[tuple[str, float, float]]:
        """Score candidates geographically.  Three-phase.

        Returns [(name, distance_score, confidence), ...] sorted by
        distance ascending (lower = better).  confidence is 0.0-1.0.
        """
        # _coords is replaced wholesale on refresh, never mutated in place,
        # so the reference is a consistent snapshot — no need to copy several
        # thousand entries for every ambiguous hop.
        with self._lock:
            coords = self._coords

        # Gather coordinates
        neighbor_coords = [(n, coords[n]) for n in resolved_neighbors if n in coords]
        cand_coords = {c: coords[c] for c in candidates if c in coords}

        if len(cand_coords) < 2 or not neighbor_coords:
            return [(c, 0.0, 0.0) for c in candidates]

        # ── Phase 1: regional clustering ──
        p1 = {}
        for cname, (clat, clon) in cand_coords.items():
            dists = [self._haversine(clat, clon, nlat, nlon)
                     for _, (nlat, nlon) in neighbor_coords]
            p1[cname] = sum(dists) / len(dists)

        ranked_p1 = sorted(p1.values())
        if len(ranked_p1) >= 2 and ranked_p1[0] > 0:
            ratio = ranked_p1[1] / ranked_p1[0]
            if ratio >= 1.5:
                best = min(p1, key=p1.get)
                conf = min(0.85, 0.6 + 0.05 * min(ratio, 5))
                return self._build(candidates, cand_coords, p1, conf, best)

        # ── Phase 2: nearest-k + different-closest ──
        K = min(3, len(neighbor_coords))
        p2 = {}
        closest = {}
        for cname, (clat, clon) in cand_coords.items():
            dists = sorted(
                (self._haversine(clat, clon, nlat, nlon), nname)
                for nname, (nlat, nlon) in neighbor_coords
            )
            top_k = dists[:K]
            p2[cname] = sum(d for d, _ in top_k) / len(top_k)
            closest[cname] = top_k[0][1] if top_k else None

        ranked_p2 = sorted(p2.values())
        diff_closest = len(set(closest.values())) > 1
        if len(ranked_p2) >= 2 and ranked_p2[0] > 0:
            ratio = ranked_p2[1] / ranked_p2[0]
            if ratio >= 1.3 and diff_closest:
                best = min(p2, key=p2.get)
                conf = min(0.80, 0.55 + 0.05 * min(ratio, 5))
                return self._build(candidates, cand_coords, p2, conf, best)

        # ── Phase 3: route coherence ──
        if all_hops and len(cand_coords) <= 5:
            p3 = self._route_coherence(cand_coords, all_hops, coords)
            if p3:
                ranked_p3 = sorted(p3.values())
                if len(ranked_p3) >= 2 and ranked_p3[0] > 0:
                    ratio = ranked_p3[1] / ranked_p3[0]
                    if ratio >= 1.2:
                        best = min(p3, key=p3.get)
                        conf = min(0.75, 0.5 + 0.05 * min(ratio, 5))
                        return self._build(candidates, cand_coords, p3, conf, best)

        # Inconclusive — return Phase 1 scores with zero confidence
        best = min(p1, key=p1.get) if p1 else candidates[0]
        return self._build(candidates, cand_coords, p1, 0.0, best)

    def _route_coherence(
        self,
        cand_coords: dict[str, tuple[float, float]],
        all_hops: list[dict],
        coords: dict[str, tuple[float, float]],
    ) -> dict[str, float]:
        """Substitute each candidate into the route, measure total distance."""
        cand_names = set(cand_coords)
        scores = {}
        for cname, (clat, clon) in cand_coords.items():
            total = 0.0
            prev = None
            segments = 0
            for hop in all_hops:
                hop_cands = hop.get('candidate_names') or []
                if cname in hop_cands:
                    cur = (clat, clon)
                else:
                    # Use resolved name for this hop
                    cur = coords.get(hop.get('name', ''))
                if cur and prev:
                    total += self._haversine(prev[0], prev[1], cur[0], cur[1])
                    segments += 1
                if cur:
                    prev = cur
            if segments > 0:
                scores[cname] = total
        return scores

    @staticmethod
    def _build(
        candidates: list[str],
        cand_coords: dict[str, tuple[float, float]],
        scores: dict[str, float],
        confidence: float,
        best: str,
    ) -> list[tuple[str, float, float]]:
        """Build sorted result.  Candidates without coords get a penalty."""
        max_s = max(scores.values()) if scores else 1.0
        penalty = max_s * 2 if max_s > 0 else 1000.0
        result = []
        for c in candidates:
            if c in scores:
                conf = confidence if c == best else max(0.0, confidence - 0.2)
                result.append((c, scores[c], conf))
            else:
                result.append((c, penalty, 0.0))
        result.sort(key=lambda x: x[1])
        return result
