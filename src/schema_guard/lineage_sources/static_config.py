"""Fallback lineage source: config/tables.yaml's static_dependency_map
(plan Section 4.3.3). Used when system lineage returns no edges for our
tables (no permissions, or the happy-path pipeline hasn't run yet).
"""

from __future__ import annotations

import yaml

from schema_guard.lineage_sources.system_lineage import Edge


def discover_edges_static_config(config_path: str) -> list[Edge]:
    with open(config_path, encoding="utf-8") as fh:
        config = yaml.safe_load(fh)

    edges = config.get("static_dependency_map", [])
    return [
        Edge(
            source=e["source"],
            target=e["target"],
            via_job_id=None,
            via_task=None,
            detection_mode="STATIC_CONFIG",
            confidence=0.99,
        )
        for e in edges
    ]
