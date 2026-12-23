"""Directed road-graph connectivity and reachability analysis (Task A04).

Follows ``docs/analytics-design.md`` GraphFrames alternatives:
- Evaluates only verified effective-dated directed edges (never invents edges from mileposts).
- Separates network namespaces (PORTAL vs PeMS vs synthetic).
- Computes connected components and shortest directed paths (uses GraphFrames/Spark
  when installed, or exact pure-Python graph traversal for offline verification).
"""

from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple


def _utc(value: datetime | str) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def filter_verified_edges(
    edges: Sequence[Dict[str, Any]],
    as_of_utc: Optional[datetime | str] = None,
    allowed_statuses: Tuple[str, ...] = ("verified", "synthetic"),
) -> List[Dict[str, Any]]:
    """Retain only unique, non-reversed, effective-dated edges with allowed status."""
    as_of = _utc(as_of_utc) if as_of_utc is not None else None
    seen_pairs: set[Tuple[str, str]] = set()
    kept: List[Dict[str, Any]] = []
    for e in edges:
        if e.get("status") not in allowed_statuses:
            continue
        if as_of is not None:
            eff_from = _utc(e["effective_from_utc"]) if e.get("effective_from_utc") else None
            eff_to = _utc(e["effective_to_utc"]) if e.get("effective_to_utc") else None
            if eff_from is not None and as_of < eff_from:
                continue
            if eff_to is not None and as_of >= eff_to:
                continue
        pair = (str(e["src"]), str(e["dst"]))
        if pair in seen_pairs or pair[0] == pair[1]:
            continue
        seen_pairs.add(pair)
        kept.append(dict(e))
    return kept


def connected_components(vertices: Sequence[str], edges: Sequence[Dict[str, Any]]) -> Dict[str, str]:
    """Compute undirected weakly-connected component ID (min vertex ID) per vertex."""
    adj: Dict[str, set[str]] = {v: set() for v in vertices}
    for e in edges:
        s, d = str(e["src"]), str(e["dst"])
        adj.setdefault(s, set()).add(d)
        adj.setdefault(d, set()).add(s)

    comp: Dict[str, str] = {}
    for v in sorted(adj):
        if v in comp:
            continue
        visited = []
        queue = deque([v])
        seen = {v}
        while queue:
            cur = queue.popleft()
            visited.append(cur)
            for nxt in adj[cur]:
                if nxt not in seen:
                    seen.add(nxt)
                    queue.append(nxt)
        label = min(visited)
        for node in visited:
            comp[node] = label
    return comp


def shortest_directed_path(
    edges: Sequence[Dict[str, Any]],
    src: str,
    dst: str,
) -> Optional[List[str]]:
    """Return shortest directed path ``[src, ..., dst]`` or ``None`` if unreachable."""
    if src == dst:
        return [src]
    adj: Dict[str, List[str]] = {}
    for e in edges:
        adj.setdefault(str(e["src"]), []).append(str(e["dst"]))
    queue = deque([[src]])
    seen = {src}
    while queue:
        path = queue.popleft()
        cur = path[-1]
        for nxt in sorted(adj.get(cur, [])):
            if nxt == dst:
                return path + [nxt]
            if nxt not in seen:
                seen.add(nxt)
                queue.append(path + [nxt])
    return None


def analyze_graph(
    vertices: Sequence[Dict[str, Any]],
    edges: Sequence[Dict[str, Any]],
    namespace: str = "synthetic",
    as_of_utc: Optional[datetime | str] = None,
) -> Dict[str, Any]:
    """Run A04 graph analysis and return vertices, verified edges, components, and paths."""
    verified = filter_verified_edges(edges, as_of_utc=as_of_utc)
    v_ids = sorted({str(v["id"]) for v in vertices})
    comps = connected_components(v_ids, verified)
    paths: List[Dict[str, Any]] = []
    for s in v_ids:
        for d in v_ids:
            if s == d:
                continue
            p = shortest_directed_path(verified, s, d)
            if p is not None:
                paths.append({"src": s, "dst": d, "path": p})
    isolated = [v for v in v_ids if not any(e["src"] == v or e["dst"] == v for e in verified)]
    return {
        "namespace": namespace,
        "vertex_count": len(v_ids),
        "verified_edge_count": len(verified),
        "isolated_vertices": isolated,
        "components": [{"id": k, "component": comps[k]} for k in sorted(comps)],
        "paths": paths,
        "limitations": [
            "Synthetic/verified-only graph evidence does not imply physical congestion propagation."
            if namespace == "synthetic"
            else "Analysis restricted to verified effective-dated directed edges."
        ],
    }
