"""Selector capture, binding, and evidence-scope checks."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any

from langchain_core.tools import ToolException

from origintracer_agent.backend import validate_pid
from origintracer_agent.state import InvestigationState
from origintracer_agent.tools import READ_ONLY_TOOLS


def _unique(values: list[str]) -> list[str]:
    """Keep the first occurrence of each non-empty string."""
    return list(
        dict.fromkeys(
            value.strip() for value in values if value.strip()
        )
    )


def _deliverable_id(description: str) -> str:
    """Create a stable opaque identifier for a requested output."""
    digest = hashlib.sha1(
        description.strip().casefold().encode("utf-8")
    ).hexdigest()[:10]
    return f"deliverable-{digest}"


def _explicit_request_selectors(
    request: str,
) -> dict[str, list[str]]:
    """Extract explicit, labeled selector values from a request.

    Parameters
    ----------
    request : str
        Latest user request.

    Returns
    -------
    dict[str, list[str]]
        Exact values introduced by a recognizable selector label.
    """
    selector_fields = {
        "worker_pid",
        "worker_instance_id",
    }
    for tool in READ_ONLY_TOOLS:
        for field in getattr(tool, "args", {}):
            if field in {
                "service",
                "service_name",
                "probe",
                "probe_type",
                "system",
                "pid",
            } or field.endswith(
                ("_id", "_pid", "_name", "_type")
            ):
                selector_fields.add(field)

    selectors: dict[str, list[str]] = {}
    for field in selector_fields:
        labels = {field.replace("_", " ")}
        if field.endswith("_id"):
            label = field[:-3].replace("_", " ")
            labels.add(f"{label} id")
            if label == "trace":
                labels.add("trace with id")
        if field == "service_name":
            labels.add("service")
        elif field == "probe_type":
            labels.add("probe")
        elif field == "pid":
            labels.add("worker pid")

        result_field = {
            "service_name": "service",
            "probe_type": "probe",
            "pid": "worker_pid",
        }.get(field, field)
        matches: list[str] = []
        for label in labels:
            plural_id = r"s?" if label.endswith(" id") else ""
            pattern = (
                rf"\b{re.escape(label)}{plural_id}\b\s*"
                rf"(?:(?:is|:|=|#)\s*)?[`\"']?"
                r"([A-Za-z0-9_.:@/-]{2,}"
                r"(?:\s*(?:,|and|&)\s*[A-Za-z0-9_.:@/-]{2,})*)"
            )
            for match in re.finditer(
                pattern, request, re.IGNORECASE
            ):
                matches.extend(
                    value.rstrip(".,;:)")
                    for value in re.split(
                        r"\s*(?:,|and|&)\s*", match.group(1)
                    )
                )
        values = _unique(matches)
        if values:
            selectors[result_field] = _unique(
                selectors.get(result_field, []) + values
            )
    return selectors


def _selector_values(value: Any, field: str) -> set[str]:
    """Collect exact returned values for one selector field.

    Parameters
    ----------
    value : Any
        Nested tool result to inspect.
    field : str
        Selector name whose returned values should be collected.

    Returns
    -------
    set[str]
        Distinct values found under the selector's recognized result keys.
    """
    aliases = {
        "worker_pid": {"worker_pid", "pid"},
        "worker_instance_id": {"worker_instance_id"},
        "service": {"service", "service_name"},
        "service_name": {"service", "service_name"},
        "probe": {"probe", "probe_type"},
        "probe_type": {"probe", "probe_type"},
        "node_id": {"node_id", "id"},
        "rule": {"rule", "rule_name"},
    }.get(field, {field})
    found: set[str] = set()
    if isinstance(value, dict):
        for key, nested in value.items():
            if key in aliases and isinstance(nested, (str, int)):
                found.add(str(nested))
            found.update(_selector_values(nested, field))
    elif isinstance(value, list):
        for nested in value:
            found.update(_selector_values(nested, field))
    return found


def _evidence_matches_selectors(
    evidence: dict[str, Any], selectors: dict[str, Any]
) -> bool:
    """Check that evidence matches the supplied selector values.

    Parameters
    ----------
    evidence : dict[str, Any]
        Recorded tool evidence, including its result and query string.
    selectors : dict[str, list[str]]
        Exact expected selector values.

    Returns
    -------
    bool
        Whether the evidence result or its exact query matches the selectors.
    """
    if not selectors:
        return True
    result = evidence.get("result")
    query = str(evidence.get("query", ""))
    for field, raw_values in selectors.items():
        values = (
            [str(value) for value in raw_values]
            if isinstance(raw_values, list)
            else [str(raw_values)]
        )
        returned = _selector_values(result, field)
        if field in evidence:
            returned.add(str(evidence[field]))
        if returned:
            if not set(values).issubset(returned):
                return False
        else:
            serialized = json.dumps(
                result, ensure_ascii=False, default=str
            )
            if not any(
                expected.casefold() in query.casefold()
                or expected.casefold() in serialized.casefold()
                for expected in values
            ):
                return False
    return True


def _tool_selector_fields(tool_names: set[str]) -> set[str]:
    """Return selector fields supported by planned read tools.

    Parameters
    ----------
    tool_names : set[str]
        Read-only tool names planned for a step or deliverable.

    Returns
    -------
    set[str]
        Tool argument names that can be populated from explicit selectors.
    """
    fields: set[str] = set()
    for tool in READ_ONLY_TOOLS:
        if getattr(tool, "name", None) in tool_names:
            fields.update(getattr(tool, "args", {}).keys())
    if fields.intersection({"service", "service_name"}):
        fields.add("service")
    if fields.intersection({"probe", "probe_type"}):
        fields.add("probe")
    return fields


def _step_has_matching_evidence(
    step: dict[str, Any], evidence: list[dict[str, Any]]
) -> bool:
    """Return whether planned reads have evidence in the step's scope.

    Parameters
    ----------
    step : dict[str, Any]
        Planned step with tool names and exact selectors.
    evidence : list of dict[str, Any]
        Recorded tool observations.

    Returns
    -------
    bool
        Whether each planned tool has at least one matching observation.
    """
    tool_names = {
        str(name) for name in step.get("suggested_tools", [])
    }
    selectors = step.get("selectors", {})
    return bool(tool_names) and all(
        any(
            str(item.get("tool")) == tool_name
            and _evidence_matches_selectors(item, selectors)
            for item in evidence
        )
        for tool_name in tool_names
    )


def _bind_planned_selectors_to_calls(
    tool_calls: list[dict[str, Any]],
    pending_steps: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Apply planned selector values to compatible tool arguments.

    Parameters
    ----------
    tool_calls : list of dict[str, Any]
        Model-proposed read-only calls for the current round.
    pending_steps : list of dict[str, Any]
        Planned reads that still lack matching evidence.

    Returns
    -------
    list of dict[str, Any]
        Calls with selector arguments aligned to the planned reads.
    """
    aliases = {
        "service": {"service", "service_name"},
        "probe": {"probe", "probe_type"},
        "worker_pid": {"worker_pid", "pid"},
        "node_id": {"node_id", "node"},
        "rule": {"rule", "rule_name", "rule_id"},
    }
    schemas = {
        str(tool.name): set(tool.args)
        for tool in READ_ONLY_TOOLS
    }
    used_steps: set[str] = set()
    bound_calls: list[dict[str, Any]] = []
    for call in tool_calls:
        name = str(call.get("name", ""))
        candidates = [
            step
            for step in pending_steps
            if name in step.get("suggested_tools", [])
            and str(step.get("id", "")) not in used_steps
        ]
        if not candidates:
            bound_calls.append(call)
            continue
        selected = candidates[0]
        args = dict(call.get("args") or {})
        for field, expected in selected.get(
            "selectors", {}
        ).items():
            if isinstance(expected, list):
                if len(expected) != 1:
                    continue
                expected = expected[0]
            supported = aliases.get(
                field, {field}
            ) & schemas.get(name, set())
            if supported:
                arg_name = next(
                    (
                        key
                        for key in sorted(supported)
                        if key in args
                    ),
                    sorted(supported)[0],
                )
                args[arg_name] = expected
        updated = dict(call)
        updated["args"] = args
        bound_calls.append(updated)
        used_steps.add(str(selected.get("id", "")))
    return bound_calls


def _cited_evidence_covers_selectors(
    evidence: list[dict[str, Any]],
    evidence_ids: set[str],
    selectors: dict[str, Any],
    tool_names: set[str] | None = None,
) -> bool:
    """Check whether cited evidence covers every requested selector.

    Parameters
    ----------
    evidence : list of dict[str, Any]
        All recorded evidence available to the assessment.
    evidence_ids : set[str]
        Evidence identifiers cited by the assessment.
    selectors : dict[str, Any]
        Exact selector values required by the requested output.
    tool_names : set[str], optional
        Tool names allowed to support the output.

    Returns
    -------
    bool
        Whether cited evidence from the allowed tools matches each value.
    """
    selected = [
        item
        for item in evidence
        if str(item.get("evidence_id")) in evidence_ids
        and (
            not tool_names or str(item.get("tool")) in tool_names
        )
    ]
    for field, raw_values in selectors.items():
        values = (
            [str(value) for value in raw_values]
            if isinstance(raw_values, list)
            else [str(raw_values)]
        )
        for expected in values:
            if not any(
                _evidence_matches_selectors(
                    item, {field: [expected]}
                )
                for item in selected
            ):
                return False
    return True


def _claim_id(claim: str) -> str:
    """Create a repeatable identifier for a hypothesis claim."""
    digest = hashlib.sha1(
        claim.casefold().strip().encode("utf-8")
    ).hexdigest()
    return f"hyp-{digest[:10]}"


def _valid_pid_text(value: Any) -> str | None:
    """Return a canonical positive PID string or None."""
    try:
        return str(validate_pid(value))
    except ToolException:
        return None


def _overview_scope_value(value: Any) -> str | None:
    """Normalize the structured choice returned by the scope interrupt.

    The interrupt exposes `all` and `selected` as explicit UI choices. A
    free-form resume value that does not map to either is treated as invalid
    and surfaced for clarification rather than silently choosing a scope.
    """
    if isinstance(value, dict):
        value = value.get(
            "scope", value.get("choice", value.get("resume"))
        )
    text = str(value or "").strip().casefold()
    if text in {"all", "all workers", "all processes", "fleet"}:
        return "all"
    if text in {
        "selected",
        "selected worker",
        "current",
        "current worker",
        "this worker",
    }:
        return "selected"
    return None


def _candidate_investigation_id(
    state: InvestigationState,
) -> str:
    """Reuse a candidate ID only while the selected worker instance is stable.

    The planner decides whether the request continues the investigation; this
    function only checks identity so wording does not control continuity.
    """
    existing_id = state.get("investigation_id")
    selected_pid = _valid_pid_text(state.get("worker_pid"))
    previous_pid = _valid_pid_text(
        state.get("investigation_pid")
    )
    selected_instance = state.get("worker_instance_id")
    previous_instance = state.get("investigation_instance_id")
    same_worker = (
        previous_pid is None or selected_pid == previous_pid
    ) and (
        previous_instance is None
        or selected_instance is None
        or selected_instance == previous_instance
    )
    if existing_id and same_worker:
        return str(existing_id)
    return uuid.uuid4().hex
