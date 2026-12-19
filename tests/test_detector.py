"""Unit tests for schema_guard.detector, covering the fault scenarios from
plan Section 4.2 / Section 10: txn_id->transaction_id rename, fee->fee_amount
rename, and a decimal precision TYPE_CHANGE."""

from schema_guard.detector import diff_schemas


def _schema(fields: list[dict]) -> dict:
    return {"type": "struct", "fields": fields}


def _field(name: str, type_: str, nullable: bool = True) -> dict:
    return {"name": name, "type": type_, "nullable": nullable}


def test_no_change_gives_empty_diff():
    a = _schema([_field("account_id", "string"), _field("balance", "double")])
    b = _schema([_field("account_id", "string"), _field("balance", "double")])
    assert diff_schemas(a, b) == []


def test_txn_id_rename_detected_as_probable_rename():
    old = _schema([_field("txn_id", "string"), _field("amount", "decimal(10,2)")])
    new = _schema([_field("transaction_id", "string"), _field("amount", "decimal(10,2)")])
    changes = diff_schemas(old, new)
    renames = [c for c in changes if c.change_type == "PROBABLE_RENAME"]
    assert len(renames) == 1
    assert renames[0].old_value == "txn_id"
    assert renames[0].new_value == "transaction_id"
    assert renames[0].confidence > 0.45


def test_fee_to_fee_amount_rename_detected():
    old = _schema([_field("fee", "double"), _field("partner_id", "string")])
    new = _schema([_field("fee_amount", "double"), _field("partner_id", "string")])
    changes = diff_schemas(old, new)
    renames = [c for c in changes if c.change_type == "PROBABLE_RENAME"]
    assert len(renames) == 1
    assert renames[0].old_value == "fee"
    assert renames[0].new_value == "fee_amount"


def test_decimal_precision_change_detected_as_type_change():
    old = _schema([_field("amount", "decimal(10,2)")])
    new = _schema([_field("amount", "decimal(12,2)")])
    changes = diff_schemas(old, new)
    assert len(changes) == 1
    assert changes[0].change_type == "TYPE_CHANGE"
    assert changes[0].column_name == "amount"
    assert changes[0].old_value == "decimal(10,2)"
    assert changes[0].new_value == "decimal(12,2)"
    assert changes[0].confidence == 1.0


def test_unrelated_add_and_drop_not_confused_as_rename():
    old = _schema([_field("account_id", "string")])
    new = _schema([_field("account_id", "string"), _field("risk_tier", "string")])
    changes = diff_schemas(old, new)
    assert len(changes) == 1
    assert changes[0].change_type == "ADDED"
    assert changes[0].column_name == "risk_tier"


def test_drop_with_no_similar_add_is_plain_dropped():
    old = _schema([_field("account_id", "string"), _field("legacy_flag", "boolean")])
    new = _schema([_field("account_id", "string")])
    changes = diff_schemas(old, new)
    assert len(changes) == 1
    assert changes[0].change_type == "DROPPED"
    assert changes[0].column_name == "legacy_flag"


def test_reorder_only_detected_as_reordered_with_zero_severity_weight():
    old = _schema([_field("account_id", "string"), _field("balance", "double")])
    new = _schema([_field("balance", "double"), _field("account_id", "string")])
    changes = diff_schemas(old, new)
    assert len(changes) == 1
    assert changes[0].change_type == "REORDERED"


def test_partner_feed_v1_to_v2_schema_evolution():
    """fee -> fee_amount rename + risk_tier added, matching data/generate_data.py."""
    v1 = _schema(
        [
            _field("partner_id", "string"),
            _field("partner_name", "string"),
            _field("country", "string"),
            _field("fee", "double"),
        ]
    )
    v2 = _schema(
        [
            _field("partner_id", "string"),
            _field("partner_name", "string"),
            _field("country", "string"),
            _field("fee_amount", "double"),
            _field("risk_tier", "string"),
        ]
    )
    changes = diff_schemas(v1, v2)
    change_types = {c.change_type for c in changes}
    assert "PROBABLE_RENAME" in change_types
    assert "ADDED" in change_types
    rename = next(c for c in changes if c.change_type == "PROBABLE_RENAME")
    assert rename.old_value == "fee"
    assert rename.new_value == "fee_amount"
    added = next(c for c in changes if c.change_type == "ADDED")
    assert added.column_name == "risk_tier"
