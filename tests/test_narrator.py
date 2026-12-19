"""Unit tests for schema_guard.narrator — template is default/first-class,
AI polish is opt-in with safe fallback on any failure."""

from schema_guard.narrator import IncidentCard, ModelConfig, narrate, render_template


def _card(**overrides):
    defaults = dict(
        incident_id="SG-20261219-001",
        changed_table="mourya_s.banking.silver_transactions",
        job_id=42,
        change_type="PROBABLE_RENAME",
        change_detail=[
            {"evidence": "Probable rename: 'txn_id' -> 'transaction_id' (name similarity 0.50, type unchanged: string)"}
        ],
        blast_radius={
            "mourya_s.banking.gold_customer_360": {"hops": 1, "severity": "HIGH"},
        },
        impact_score=0.65,
        risk_score=0.72,
        priority="P1",
        lineage_mode="STATIC_CONFIG",
    )
    defaults.update(overrides)
    return IncidentCard(**defaults)


def test_template_cites_job_id():
    text = render_template(_card())
    assert "job_id=42" in text


def test_template_cites_change_evidence():
    text = render_template(_card())
    assert "txn_id" in text
    assert "transaction_id" in text


def test_template_cites_blast_radius():
    text = render_template(_card())
    assert "gold_customer_360" in text
    assert "HIGH" in text


def test_template_reports_missing_lineage_explicitly():
    card = _card(lineage_mode="NO_LINEAGE_AVAILABLE", blast_radius={})
    text = render_template(card)
    assert "not available" in text
    assert "not guessed" in text or "not be computed" in text


def test_template_reports_missing_evidence_as_literal_string():
    card = _card(change_type=None)
    text = render_template(card)
    assert "EVIDENCE NOT FOUND" in text


def test_narrate_default_is_template_no_network():
    result = narrate(_card())
    assert result["source"] == "template"
    assert "SG-20261219-001" in result["narrative"]


def test_narrate_falls_back_to_template_on_ai_failure():
    """provider=openai_compatible with an unreachable endpoint must fall
    back to the template, not raise or return an error string."""
    config = ModelConfig(
        provider="openai_compatible",
        endpoint_url="http://localhost:1/does-not-exist",
        token="fake",
        model_name="fake-model",
        timeout_s=1,
    )
    result = narrate(_card(), model_config=config)
    assert result["source"] == "template"
    assert "SG-20261219-001" in result["narrative"]


def test_narrate_provider_none_is_also_template():
    config = ModelConfig(provider="none")
    result = narrate(_card(), model_config=config)
    assert result["source"] == "template"
