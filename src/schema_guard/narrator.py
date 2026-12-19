"""Incident narrator (plan Section 6.1). Deterministic template is the
default and a first-class mode on its own — not a fallback, no warning
banner. AI polish is opt-in only: a caller supplies a ModelConfig with their
own endpoint/credentials; the framework ships with no default model and no
embedded credentials. Any AI failure, timeout, or ungrounded-claim risk falls
back to the template unchanged.

Grounding rule (enforced by construction in the template, and by instruction
when AI polish is used): every claim cites a concrete field from the
evidence passed in. Missing evidence is reported as EVIDENCE NOT FOUND,
never invented.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class ModelConfig:
    provider: str  # "databricks_ai_query" | "openai_compatible" | "none"
    endpoint_url: str | None = None
    token: str | None = None
    model_name: str | None = None
    temperature: float = 0.0
    timeout_s: int = 20


@dataclass
class IncidentCard:
    incident_id: str
    changed_table: str
    job_id: int | None
    change_type: str
    change_detail: list  # list of ColumnChange-like dicts/objects
    blast_radius: dict  # {table: {hops, severity}}
    impact_score: float
    risk_score: float
    priority: str
    lineage_mode: str  # SYSTEM_LINEAGE | STATIC_CONFIG | NO_LINEAGE_AVAILABLE


def _evidence_or_missing(value, label: str) -> str:
    if value is None or value == "":
        return f"EVIDENCE NOT FOUND ({label})"
    return str(value)


def render_template(card: IncidentCard) -> str:
    """Build the full incident narrative from metadata fields only. Every
    sentence cites a concrete field on `card` — no invented claims."""
    lines = [
        f"Incident {card.incident_id}: schema change detected on {card.changed_table}"
        + (f" (job_id={card.job_id})" if card.job_id is not None else ""),
        f"Change type: {_evidence_or_missing(card.change_type, 'change_type')}.",
    ]

    if card.change_detail:
        change_lines = []
        for c in card.change_detail:
            evidence = c.get("evidence") if isinstance(c, dict) else getattr(c, "evidence", None)
            change_lines.append(_evidence_or_missing(evidence, "change_detail.evidence"))
        lines.append("Detected changes: " + "; ".join(change_lines) + ".")
    else:
        lines.append("Detected changes: EVIDENCE NOT FOUND (change_detail).")

    if card.lineage_mode == "NO_LINEAGE_AVAILABLE":
        lines.append(
            "Downstream impact: lineage is not available for this table "
            "(no system lineage recorded and no fallback mapping configured) — "
            "blast radius cannot be computed. This is reported explicitly, not guessed."
        )
    elif card.blast_radius:
        affected = ", ".join(
            f"{table} ({info['hops']} hop{'s' if info['hops'] != 1 else ''}, {info['severity']})"
            for table, info in card.blast_radius.items()
        )
        lines.append(
            f"Downstream impact ({card.lineage_mode}): {len(card.blast_radius)} table(s) affected: {affected}."
        )
    else:
        lines.append(f"Downstream impact ({card.lineage_mode}): no downstream tables affected.")

    lines.append(
        f"Impact score: {_evidence_or_missing(card.impact_score, 'impact_score')}. "
        f"Risk score: {_evidence_or_missing(card.risk_score, 'risk_score')}. "
        f"Priority: {_evidence_or_missing(card.priority, 'priority')}."
    )

    return " ".join(lines)


def _call_databricks_ai_query(spark, model_config: ModelConfig, prompt: str) -> str | None:
    """Calls a workspace model via SQL ai_query(). Returns None on any failure
    so the caller falls back to the template — never raises past this point."""
    try:
        escaped_prompt = prompt.replace("'", "''")
        row = spark.sql(
            f"SELECT ai_query('{model_config.model_name}', '{escaped_prompt}') AS response"
        ).collect()[0]
        return row["response"]
    except Exception:
        return None


def _call_openai_compatible(model_config: ModelConfig, prompt: str) -> str | None:
    """Calls an external OpenAI-compatible endpoint with user-supplied
    credentials. Returns None on any failure (timeout, bad auth, network) so
    the caller falls back to the template."""
    try:
        import urllib.request
        import json as _json

        body = _json.dumps(
            {
                "model": model_config.model_name,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": model_config.temperature,
            }
        ).encode()
        req = urllib.request.Request(
            model_config.endpoint_url,
            data=body,
            headers={
                "Authorization": f"Bearer {model_config.token}",
                "Content-Type": "application/json",
            },
        )
        with urllib.request.urlopen(req, timeout=model_config.timeout_s) as resp:
            payload = _json.loads(resp.read())
            return payload["choices"][0]["message"]["content"]
    except Exception:
        return None


def narrate(card: IncidentCard, model_config: ModelConfig | None = None, spark=None) -> dict:
    """Returns {"narrative": str, "source": "template" | "ai_polish:<provider>/<model_name>"}.

    model_config=None (default): pure deterministic template, no network call,
    no warning — a complete, first-class result on its own.

    model_config supplied: the template is built first (already grounded),
    then optionally rewritten by the configured model with an instruction to
    rewrite only, not add facts. Any failure falls back to the template
    unchanged, silently from the caller's perspective except for the
    `source` field, which always says which path actually produced the text.
    """
    template = render_template(card)

    if model_config is None or model_config.provider == "none":
        return {"narrative": template, "source": "template"}

    prompt = (
        "Rewrite the following incident report in clear, concise prose for a banking "
        "operations reviewer. Do not add any fact not already present in the text below. "
        "If you cannot find a fact, do not invent one.\n\n" + template
    )

    if model_config.provider == "databricks_ai_query":
        polished = _call_databricks_ai_query(spark, model_config, prompt)
    elif model_config.provider == "openai_compatible":
        polished = _call_openai_compatible(model_config, prompt)
    else:
        polished = None

    if polished:
        return {
            "narrative": polished,
            "source": f"ai_polish:{model_config.provider}/{model_config.model_name}",
        }

    return {"narrative": template, "source": "template"}
