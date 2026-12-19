"""Unit tests for schema_guard.impact, using the actual static dependency
graph from config/tables.yaml. The plan's verify step (Section 4.4) asserts:
a change on silver_transactions yields gold_daily_txn_summary=1 hop,
gold_risk_exposure=1 hop, gold_customer_360=1 hop (all Gold tables are direct
children of silver_transactions in our actual static graph — see note below)."""

from schema_guard.impact import blast_radius, change_type_weight, impact_score, severity

# Mirrors config/tables.yaml static_dependency_map exactly.
EDGES = [
    ("mourya_s.banking.bronze_accounts", "mourya_s.banking.silver_accounts"),
    ("mourya_s.banking.bronze_transactions", "mourya_s.banking.silver_transactions"),
    ("mourya_s.banking.bronze_partners", "mourya_s.banking.silver_partners"),
    ("mourya_s.banking.silver_accounts", "mourya_s.banking.gold_customer_360"),
    ("mourya_s.banking.silver_transactions", "mourya_s.banking.gold_customer_360"),
    ("mourya_s.banking.silver_transactions", "mourya_s.banking.gold_daily_txn_summary"),
    ("mourya_s.banking.silver_transactions", "mourya_s.banking.gold_risk_exposure"),
    ("mourya_s.banking.silver_partners", "mourya_s.banking.gold_risk_exposure"),
    ("mourya_s.banking.silver_accounts", "mourya_s.banking.gold_risk_exposure"),
]


def test_blast_radius_from_silver_transactions():
    radius = blast_radius("mourya_s.banking.silver_transactions", EDGES)
    # All three Gold tables are direct (1-hop) children of silver_transactions
    # in the actual static graph in config/tables.yaml.
    assert radius == {
        "mourya_s.banking.gold_customer_360": 1,
        "mourya_s.banking.gold_daily_txn_summary": 1,
        "mourya_s.banking.gold_risk_exposure": 1,
    }


def test_blast_radius_from_bronze_is_two_hops_to_gold():
    radius = blast_radius("mourya_s.banking.bronze_transactions", EDGES)
    assert radius["mourya_s.banking.silver_transactions"] == 1
    assert radius["mourya_s.banking.gold_customer_360"] == 2
    assert radius["mourya_s.banking.gold_daily_txn_summary"] == 2
    assert radius["mourya_s.banking.gold_risk_exposure"] == 2


def test_blast_radius_excludes_changed_table_itself():
    radius = blast_radius("mourya_s.banking.silver_accounts", EDGES)
    assert "mourya_s.banking.silver_accounts" not in radius


def test_blast_radius_caps_at_max_hops():
    radius = blast_radius("mourya_s.banking.bronze_transactions", EDGES, max_hops=1)
    assert radius == {"mourya_s.banking.silver_transactions": 1}


def test_severity_thresholds():
    assert severity(1) == "HIGH"
    assert severity(2) == "MEDIUM"
    assert severity(3) == "LOW"
    assert severity(0) == "HIGH"


def test_change_type_weight_takes_max():
    assert change_type_weight(["ADDED", "DROPPED"]) == 1.0
    assert change_type_weight(["ADDED"]) == 0.3
    assert change_type_weight([]) == 0.0


def test_impact_score_formula():
    # change_type_weight=1.0 (DROP), downstream_count=3/5=0.6, criticality=0.7
    # (silver), sla_breach=0 -> 0.45*1.0 + 0.25*0.6 + 0.20*0.7 + 0.10*0 = 0.74
    blast = {"a": 1, "b": 1, "c": 2}
    score = impact_score(["DROPPED"], blast, "silver", sla_breached=False)
    assert score == 0.74


def test_impact_score_with_sla_breach_and_gold_layer():
    # ctw=0.8 (TYPE_CHANGE), downstream=0/5=0, criticality=1.0 (gold), sla=1.0
    # -> 0.45*0.8 + 0.25*0 + 0.20*1.0 + 0.10*1.0 = 0.66
    score = impact_score(["TYPE_CHANGE"], {}, "gold", sla_breached=True)
    assert score == 0.66
