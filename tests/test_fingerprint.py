"""Unit tests for schema_guard.fingerprint — pure, no Spark needed."""

from schema_guard.fingerprint import compute_schema_hash


def _schema(fields: list[dict]) -> dict:
    return {"type": "struct", "fields": fields}


def _field(name: str, type_: str, nullable: bool = True) -> dict:
    return {"name": name, "type": type_, "nullable": nullable}


def test_column_reorder_does_not_change_hash():
    a = _schema([_field("account_id", "string"), _field("balance", "double")])
    b = _schema([_field("balance", "double"), _field("account_id", "string")])
    assert compute_schema_hash(a) == compute_schema_hash(b)


def test_nested_field_type_change_changes_hash():
    a = _schema(
        [
            _field(
                "partner",
                {
                    "type": "struct",
                    "fields": [_field("fee", "double")],
                },
            )
        ]
    )
    b = _schema(
        [
            _field(
                "partner",
                {
                    "type": "struct",
                    "fields": [_field("fee", "decimal(10,2)")],
                },
            )
        ]
    )
    assert compute_schema_hash(a) != compute_schema_hash(b)


def test_audit_columns_excluded_from_hash():
    a = _schema([_field("account_id", "string")])
    b = _schema([_field("account_id", "string"), _field("_ingestion_ts", "timestamp")])
    assert compute_schema_hash(a) == compute_schema_hash(b)


def test_identical_schema_same_hash():
    a = _schema([_field("txn_id", "string"), _field("amount", "decimal(10,2)")])
    b = _schema([_field("txn_id", "string"), _field("amount", "decimal(10,2)")])
    assert compute_schema_hash(a) == compute_schema_hash(b)
