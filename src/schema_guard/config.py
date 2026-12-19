"""Central configuration for Schema Guard.

All catalog/schema references flow through here so the library is
reusable across any Databricks workspace — no hardcoded names.
"""

from __future__ import annotations

_CATALOG: str = "mourya_s"
_GUARD_SCHEMA: str = "schema_guard"


def configure(catalog: str, guard_schema: str = "schema_guard") -> None:
    """Set the catalog and schema that Schema Guard writes metadata to.

    Call this once at the start of your notebook/script before any
    scan/guard calls:

        import schema_guard
        schema_guard.configure(catalog="my_catalog", guard_schema="my_schema")
    """
    global _CATALOG, _GUARD_SCHEMA
    _CATALOG = catalog
    _GUARD_SCHEMA = guard_schema


def get_catalog() -> str:
    return _CATALOG


def get_guard_schema() -> str:
    return _GUARD_SCHEMA


def fqn(table: str) -> str:
    """Return fully-qualified `catalog.schema.table`."""
    return f"{_CATALOG}.{_GUARD_SCHEMA}.{table}"
