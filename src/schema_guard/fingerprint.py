"""Schema Fingerprint Engine (plan Section 4.1).

Deterministic SHA-256 fingerprint of a Spark schema. Pure functions operating on
the dict produced by StructType.jsonValue() — no Spark import required, so this
module is unit-testable without a cluster.

Canonicalization rules (exact, per plan):
  1. Columns sorted by name (pure reorder does not change the hash; ordinal is
     tracked separately in column_metadata for REORDERED detection).
  2. Each column contributes (name, type_string, nullable) only — comments ignored.
  3. Nested/complex types are recursively normalized, not stringified opaquely.
  4. Audit columns (config/tables.yaml: audit_columns) are excluded from the hash.
"""

from __future__ import annotations

import hashlib
import json

DEFAULT_AUDIT_COLUMNS = frozenset(
    {"_ingestion_ts", "_source_file", "_batch_id", "_version", "_ingestion_date"}
)


def _canonicalize_type(data_type: dict | str) -> dict | str:
    """Recursively normalize a Spark SQL type (from jsonValue()) into a
    deterministic, comparable structure. Primitive types are plain strings;
    struct/array/map types are recursively normalized dicts."""
    if isinstance(data_type, str):
        return data_type

    type_name = data_type.get("type")

    if type_name == "struct":
        fields = sorted(
            (
                {
                    "name": f["name"],
                    "type": _canonicalize_type(f["type"]),
                    "nullable": f["nullable"],
                }
                for f in data_type.get("fields", [])
            ),
            key=lambda f: f["name"],
        )
        return {"type": "struct", "fields": fields}

    if type_name == "array":
        return {
            "type": "array",
            "elementType": _canonicalize_type(data_type["elementType"]),
            "containsNull": data_type.get("containsNull", True),
        }

    if type_name == "map":
        return {
            "type": "map",
            "keyType": _canonicalize_type(data_type["keyType"]),
            "valueType": _canonicalize_type(data_type["valueType"]),
            "valueContainsNull": data_type.get("valueContainsNull", True),
        }

    # Unknown complex type shape: fall back to its own sorted-key JSON representation
    # rather than opaque str(), so equivalent-but-reordered dicts still hash equal.
    return json.loads(json.dumps(data_type, sort_keys=True))


def canonical_schema(schema_dict: dict, audit_columns: frozenset[str] = DEFAULT_AUDIT_COLUMNS) -> str:
    """Deterministic canonical JSON of a schema dict (StructType.jsonValue()).

    Excludes audit columns, sorts remaining columns by name, and recursively
    canonicalizes nested types.
    """
    fields = [f for f in schema_dict.get("fields", []) if f["name"] not in audit_columns]
    canonical_fields = sorted(
        (
            {
                "name": f["name"],
                "type": _canonicalize_type(f["type"]),
                "nullable": f["nullable"],
            }
            for f in fields
        ),
        key=lambda f: f["name"],
    )
    return json.dumps({"fields": canonical_fields}, sort_keys=True)


def compute_schema_hash(schema_dict: dict, audit_columns: frozenset[str] = DEFAULT_AUDIT_COLUMNS) -> str:
    """SHA-256 hex digest of canonical_schema()."""
    canonical = canonical_schema(schema_dict, audit_columns)
    return hashlib.sha256(canonical.encode()).hexdigest()


def schema_from_table(spark, table_name: str) -> dict:
    """spark.table(table_name).schema.jsonValue() — the dict form fingerprint.py operates on."""
    return spark.table(table_name).schema.jsonValue()
