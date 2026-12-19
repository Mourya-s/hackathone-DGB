"""Impact Analysis Engine (plan Section 4.4). Pure functions operating on a
list of Edge-like (source, target) pairs — no Spark needed, unit-testable.
"""

from __future__ import annotations

from collections import deque

MAX_HOPS = 3  # cap the demo graph, per plan Section 4.4

CHANGE_TYPE_WEIGHT = {
    "DROPPED": 1.0,
    "TYPE_CHANGE": 0.8,
    "PROBABLE_RENAME": 0.5,
    "ADDED": 0.3,
    "REORDERED": 0.0,
    "MULTIPLE": 1.0,  # treat an unresolved mixed-change bucket as worst-case
}

CRITICALITY_WEIGHT = {"gold": 1.0, "silver": 0.7, "bronze": 0.4}


def blast_radius(changed_table: str, edges: list, max_hops: int = MAX_HOPS) -> dict[str, int]:
    """BFS over edges (objects with .source/.target attrs, or (source, target)
    tuples). Returns {downstream_table: hops}, excluding changed_table itself,
    capped at max_hops."""
    adjacency: dict[str, list[str]] = {}
    for e in edges:
        source = e.source if hasattr(e, "source") else e[0]
        target = e.target if hasattr(e, "target") else e[1]
        adjacency.setdefault(source, []).append(target)

    visited: dict[str, int] = {}
    queue = deque([(changed_table, 0)])
    seen = {changed_table}

    while queue:
        node, hops = queue.popleft()
        if hops >= max_hops:
            continue
        for neighbor in adjacency.get(node, []):
            if neighbor in seen:
                continue
            seen.add(neighbor)
            visited[neighbor] = hops + 1
            queue.append((neighbor, hops + 1))

    return visited


def severity(hops: int) -> str:
    """HIGH at 1 hop, MEDIUM at 2, LOW at >=3 (plan Section 4.4)."""
    if hops <= 1:
        return "HIGH"
    if hops == 2:
        return "MEDIUM"
    return "LOW"


def change_type_weight(change_types: list[str]) -> float:
    if not change_types:
        return 0.0
    return max(CHANGE_TYPE_WEIGHT.get(ct, 0.5) for ct in change_types)


def impact_score(
    change_types: list[str],
    blast: dict[str, int],
    layer: str,
    sla_breached: bool,
) -> float:
    """0-1, weighted exactly per plan Section 4.4:
    0.45*change_type_weight + 0.25*downstream_count + 0.20*criticality + 0.10*sla_breach
    """
    ctw = change_type_weight(change_types)
    downstream_count = min(1.0, len(blast) / 5)
    criticality = CRITICALITY_WEIGHT.get(layer, 0.4)
    sla = 1.0 if sla_breached else 0.0

    score = 0.45 * ctw + 0.25 * downstream_count + 0.20 * criticality + 0.10 * sla
    return round(score, 2)


def blast_radius_with_severity(changed_table: str, edges: list, max_hops: int = MAX_HOPS) -> dict[str, dict]:
    """{downstream_table: {hops, severity}} — the shape stored in impact_reports.blast_radius."""
    radius = blast_radius(changed_table, edges, max_hops)
    return {table: {"hops": hops, "severity": severity(hops)} for table, hops in radius.items()}
