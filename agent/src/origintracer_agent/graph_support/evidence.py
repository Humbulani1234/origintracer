"""Bounded evidence projections supplied to the investigation assessor."""

from __future__ import annotations

import json
import re
from typing import Any

from .limits import (
    _MAX_EVIDENCE_TEXT_CHARS,
    _MAX_GRAPH_ROWS_IN_PROMPT,
)
from .summaries import (
    _json_preview,
    _tool_result_summary,
    _trace_kind,
)


def _event_result_preview(result: Any) -> Any:
    """Group all returned events by trace ID in a compact, loss-aware form."""
    event_result = (
        result.get("result", result)
        if isinstance(result, dict)
        else result
    )
    if not isinstance(event_result, dict):
        return event_result
    rows = event_result.get("data")
    if not isinstance(rows, list):
        return event_result

    event_fields = (
        "probe",
        "service",
        "name",
        "ts",
        "timestamp",
        "duration_ms",
        "duration_ns",
        "inter_event_gap_ms",
        "span_id",
        "parent_span_id",
        "pid",
        "tid",
        "worker_pid",
        "metadata",
    )
    groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        trace_id = str(row.get("trace_id") or "unassociated")
        groups.setdefault(trace_id, []).append(row)

    trace_groups = []
    for trace_id, group_rows in groups.items():
        probes = list(
            dict.fromkeys(
                str(row["probe"])
                for row in group_rows
                if row.get("probe") is not None
            )
        )
        services = list(
            dict.fromkeys(
                str(row["service"])
                for row in group_rows
                if row.get("service") is not None
            )
        )
        names = list(
            dict.fromkeys(
                str(row["name"])
                for row in group_rows
                if row.get("name") is not None
            )
        )
        labels = " ".join(probes + names).casefold()
        trace_groups.append(
            {
                "trace_id": trace_id,
                "event_count": len(group_rows),
                "trace_kind": _trace_kind(group_rows),
                "has_start_boundary": any(
                    term in labels
                    for term in (
                        "entry",
                        "start",
                        "begin",
                        "enter",
                        "spawn",
                        "create",
                    )
                ),
                "has_end_boundary": any(
                    term in labels
                    for term in (
                        "exit",
                        "end",
                        "finish",
                        "complete",
                        "ready",
                    )
                ),
                "probes": probes,
                "services": services,
                "names": names[:8],
                "events": [
                    {
                        key: row[key]
                        for key in event_fields
                        if key in row
                    }
                    for row in group_rows
                ],
            }
        )
    preview = {
        key: value
        for key, value in event_result.items()
        if key != "data"
    }
    preview["trace_groups"] = trace_groups
    return preview


def _assessment_result_preview(
    tool: str, result: Any, *, graph_row_limit: int = 12
) -> Any:
    """Bound structured diagnostic and trace data for prompts or the UI."""
    if tool in {
        "get_worker_trace",
        "get_worker_stitched_trace",
    } and isinstance(result, dict):
        trace_result = result.get("result", result)
        if not isinstance(trace_result, dict):
            return trace_result
        stage_key = (
            "stages"
            if isinstance(trace_result.get("stages"), list)
            else "data"
        )
        stages = trace_result.get(stage_key, [])
        if not isinstance(stages, list):
            return trace_result
        stage_fields = (
            "probe",
            "service",
            "name",
            "timestamp",
            "wall_time",
            "duration_ms",
            "duration_ns",
            "recorded_duration_ms",
            "inter_event_gap_ms",
            "span_id",
            "parent_span_id",
            "start_timestamp",
            "end_timestamp",
            "inclusive_duration_ms",
            "self_time_ms",
            "self_time_child_coverage",
            "self_time_scope",
            "self_time_child_count",
            "timing_source",
            "worker_pid",
            "worker_instance_id",
            "pid",
            "tid",
            "metadata",
        )
        trace_preview = {
            key: value
            for key, value in trace_result.items()
            if key not in {stage_key, "metadata"}
        }
        trace_preview["stages"] = [
            {
                key: stage[key]
                for key in stage_fields
                if key in stage
            }
            for stage in stages
            if isinstance(stage, dict)
        ]
        if stage_key == "data":
            trace_preview["stage_count"] = trace_result.get(
                "stages", len(stages)
            )
        return trace_preview

    if tool == "get_worker_events":
        return _event_result_preview(result)

    if tool == "evaluate_worker_rules" and isinstance(
        result, dict
    ):
        matches = result.get("matches", {})
        match_rows = (
            matches.get("data", [])
            if isinstance(matches, dict)
            else []
        )
        compact_matches = []
        for row in (
            match_rows if isinstance(match_rows, list) else []
        ):
            if not isinstance(row, dict):
                continue
            detail = {
                key: row[key]
                for key in ("rule", "confidence", "explanation")
                if key in row
            }
            rule_evidence = row.get("evidence")
            if isinstance(rule_evidence, dict):
                # Preserve rule-specific fields so new framework rules do not
                # require custom assessor branches to remain inspectable.
                detail["evidence"] = rule_evidence
            hotspots = (
                rule_evidence.get("hotspot_queries", [])
                if isinstance(rule_evidence, dict)
                else []
            )
            if isinstance(hotspots, list):
                detail["hotspot_queries"] = [
                    {
                        key: hotspot[key]
                        for key in (
                            "node",
                            "call_count",
                            "pct",
                            "avg_ms",
                        )
                        if key in hotspot
                    }
                    for hotspot in hotspots
                    if isinstance(hotspot, dict)
                ]
            compact_matches.append(detail)
        return {
            "matches": compact_matches,
            "registered_rules": result.get("registered_rules"),
            "interpretation_limit": result.get(
                "interpretation_limit"
            ),
        }

    if tool == "get_live_workers_overview" and isinstance(
        result, dict
    ):
        workers = result.get("workers", [])
        preview_workers = []
        for worker in (
            workers if isinstance(workers, list) else []
        ):
            if not isinstance(worker, dict):
                continue
            status = worker.get("status")
            status_data = (
                status.get("data", status)
                if isinstance(status, dict)
                else status
            )
            if isinstance(status_data, dict):
                status = (
                    {"error": status_data["error"]}
                    if "error" in status_data
                    else {
                        key: status_data[key]
                        for key in (
                            "pid",
                            "uptime",
                            "uptime_s",
                            "active_requests",
                            "graph_nodes",
                            "graph_edges",
                            "probes_active",
                            "probes_total",
                            "rules_active",
                            "online",
                            "heartbeat_age_s",
                        )
                        if key in status_data
                    }
                )
            graph = worker.get("graph")
            if isinstance(graph, dict):
                node_rows = sorted(
                    (
                        row
                        for row in graph.get("nodes", [])
                        if isinstance(row, dict)
                    ),
                    key=lambda row: row.get("call_count", 0),
                    reverse=True,
                )
                edge_rows = sorted(
                    (
                        row
                        for row in graph.get("edges", [])
                        if isinstance(row, dict)
                    ),
                    key=lambda row: row.get("call_count", 0),
                    reverse=True,
                )
                row_limit = max(1, min(graph_row_limit, 20))
                shown_nodes = node_rows[:row_limit]
                shown_edges = edge_rows[:row_limit]
                graph = {
                    "node_count": graph.get("node_count"),
                    "edge_count": graph.get("edge_count"),
                    "nodes_preview_count": len(shown_nodes),
                    "edges_preview_count": len(shown_edges),
                    "nodes_truncated": (
                        graph.get("nodes_truncated")
                        or len(shown_nodes)
                        < (graph.get("node_count") or 0)
                    ),
                    "edges_truncated": (
                        graph.get("edges_truncated")
                        or len(shown_edges)
                        < (graph.get("edge_count") or 0)
                    ),
                    "nodes": [
                        {
                            key: row[key]
                            for key in (
                                "id",
                                "service",
                                "type",
                                "call_count",
                                "avg_ms",
                                "avg_duration_ms",
                                "metadata",
                            )
                            if key in row
                        }
                        for row in shown_nodes
                    ],
                    "edges": [
                        {
                            key: row[key]
                            for key in (
                                "source",
                                "target",
                                "type",
                                "call_count",
                            )
                            if key in row
                        }
                        for row in shown_edges
                    ],
                }
            matches = worker.get("causal_rule_matches")
            rows: Any = matches
            for _ in range(4):
                if isinstance(rows, list):
                    break
                if not isinstance(rows, dict):
                    rows = []
                    break
                rows = rows.get(
                    "data",
                    rows.get("matches", rows.get("result", [])),
                )
            worker_compact_matches: (
                list[dict[str, Any]] | dict[str, Any]
            ) = []
            if isinstance(matches, dict) and "error" in matches:
                worker_compact_matches = {
                    "error": matches["error"]
                }
            for row in (
                rows
                if isinstance(rows, list)
                and isinstance(worker_compact_matches, list)
                else []
            ):
                if not isinstance(row, dict):
                    continue
                match = {
                    key: row[key]
                    for key in (
                        "rule",
                        "confidence",
                        "explanation",
                    )
                    if key in row
                }
                details = row.get("evidence")
                if isinstance(details, dict):
                    match["evidence"] = details
                if isinstance(details, dict) and isinstance(
                    details.get("hotspot_queries"), list
                ):
                    match["hotspot_queries"] = [
                        {
                            key: item[key]
                            for key in (
                                "node",
                                "call_count",
                                "pct",
                                "avg_ms",
                            )
                            if key in item
                        }
                        for item in details["hotspot_queries"]
                        if isinstance(item, dict)
                    ]
                if isinstance(worker_compact_matches, list):
                    worker_compact_matches.append(match)
            preview_workers.append(
                {
                    "pid": worker.get("pid"),
                    "worker_instance_id": worker.get(
                        "worker_instance_id"
                    ),
                    "status": status,
                    "graph": graph,
                    "matched_rules": worker_compact_matches,
                    "registered_causal_rules": worker.get(
                        "registered_causal_rules"
                    ),
                    "section_errors": [
                        key
                        for key, value in worker.items()
                        if isinstance(value, dict)
                        and "error" in value
                    ],
                }
            )
        return {
            "total_live_workers": result.get(
                "total_live_workers"
            ),
            "workers_shown": result.get("workers_shown"),
            "workers_truncated": result.get("workers_truncated"),
            "worker_limit": result.get("worker_limit"),
            "workers": preview_workers,
            "interpretation_limits": result.get(
                "interpretation_limits", []
            ),
        }

    if tool == "get_worker_graph" and isinstance(result, dict):
        graph = result.get("data", result)
        if not isinstance(graph, dict):
            return result
        nodes = graph.get("nodes")
        edges = graph.get("edges")
        if not isinstance(nodes, list) or not isinstance(
            edges, list
        ):
            return result

        def rows_preview(
            rows: list[Any], fields: tuple[str, ...]
        ) -> dict[str, Any]:
            preview = [
                {key: row[key] for key in fields if key in row}
                for row in rows[:_MAX_GRAPH_ROWS_IN_PROMPT]
                if isinstance(row, dict)
            ]
            result_preview: dict[str, Any] = {
                "count": len(rows),
                "rows": preview,
            }
            omitted = max(0, len(rows) - len(preview))
            if omitted:
                result_preview["omitted_rows"] = omitted
            return result_preview

        graph_preview: dict[str, Any] = {
            key: value
            for key, value in result.items()
            if key not in {"data", "preview"}
        }
        if "metric" in result:
            graph_preview["metric"] = result["metric"]
        graph_preview["graph"] = {
            "nodes": rows_preview(
                nodes,
                (
                    "id",
                    "node",
                    "service",
                    "type",
                    "call_count",
                    "avg_ms",
                    "avg_duration_ms",
                    "metadata",
                ),
            ),
            "edges": rows_preview(
                edges,
                (
                    "source",
                    "target",
                    "type",
                    "call_count",
                    "weight",
                ),
            ),
        }
        return graph_preview

    if (
        tool == "get_worker_component_diagnostics"
        and isinstance(result, dict)
    ):
        preview: dict[str, Any] = {
            "shared_trace_ids": result.get(
                "shared_trace_ids", []
            )
        }
        for name, row_limit in (
            ("service_measurements", 10),
            ("system_measurements", 10),
            ("service_events", 5),
        ):
            selector_map = result.get(name)
            if not isinstance(selector_map, dict):
                continue
            sections = {}
            for selector, section in selector_map.items():
                if not isinstance(section, dict):
                    sections[str(selector)] = section
                    continue
                data = section.get("data")
                sections[str(selector)] = {
                    key: value
                    for key, value in section.items()
                    if key != "data"
                } | {
                    "data": (
                        data[:row_limit]
                        if isinstance(data, list)
                        else data
                    )
                }
                if (
                    isinstance(data, list)
                    and len(data) > row_limit
                ):
                    sections[str(selector)]["omitted_rows"] = (
                        len(data) - row_limit
                    )
            preview[name] = sections
        for name in (
            "causal_rule_matches",
            "worker_active_rules",
            "interpretation_limits",
        ):
            if name in result:
                preview[name] = result[name]
        return preview


def _assessment_evidence_item(
    item: dict[str, Any],
) -> dict[str, Any]:
    """Expose concise deterministic summaries alongside bounded raw results."""
    tool = str(item.get("tool", ""))
    result = item.get("result")
    if tool in {
        "get_worker_component_diagnostics",
        "get_worker_trace",
        "get_worker_stitched_trace",
        "get_worker_events",
        "get_worker_graph",
        "get_live_workers_overview",
        "evaluate_worker_rules",
    }:
        result_preview = _assessment_result_preview(tool, result)
    else:
        result_preview = _json_preview(
            result, _MAX_EVIDENCE_TEXT_CHARS
        )
    return {
        key: item.get(key)
        for key in (
            "evidence_id",
            "tool",
            "source",
            "worker_pid",
            "query",
            "observed_at",
        )
    } | {
        "summary": _tool_result_summary(tool, result),
        "result": result_preview,
        "normalized_evidence": _normalized_evidence_view(item),
    }


def _normalized_evidence_view(
    item: dict[str, Any],
) -> dict[str, Any]:
    """Project differing tool payloads into shared evidence semantics.

    The raw result remains available for full detail. This compact projection
    exposes measurements, rule matches, and outcome correlations consistently
    to both the assessor and deterministic validation, including values nested
    under per-worker overview responses.
    """
    measurements: list[dict[str, Any]] = []
    rule_matches: list[dict[str, Any]] = []
    outcome_correlations: list[dict[str, Any]] = []
    evidence_id = item.get("evidence_id")
    default_pid = item.get("worker_pid")

    def component_for(
        path: str, value: dict[str, Any], subject: str
    ) -> str:
        normalized_path = path.casefold()
        service = str(value.get("service", "")).casefold()
        explicit_component = value.get("component")
        label = subject.casefold()
        if (
            isinstance(explicit_component, str)
            and explicit_component
        ):
            return explicit_component.casefold()
        if any(
            token in normalized_path
            for token in ("database", "hotspot_queries", "sql")
        ) or re.search(
            r"(?:^|::)(?:select|insert|update|delete|with|pragma)\b",
            label,
        ):
            return "database"
        if (
            "asyncio" in normalized_path
            or service == "asyncio"
            or label.startswith("asyncio::")
        ):
            return "asyncio"
        if "request_latency" in normalized_path or re.match(
            r"^[^:]+::/[^ ]*$", subject
        ):
            return "request"
        return service or "unknown"

    def walk(value: Any, path: str, worker_pid: Any) -> None:
        if isinstance(value, dict):
            local_pid = value.get(
                "worker_pid", value.get("pid", worker_pid)
            )
            subject = str(
                value.get(
                    "node",
                    value.get("id", value.get("name", "")),
                )
            )
            component = component_for(path, value, subject)

            if isinstance(value.get("rule"), str) and isinstance(
                value.get("confidence"), (int, float)
            ):
                rule_matches.append(
                    {
                        "worker_pid": (
                            str(local_pid)
                            if local_pid is not None
                            else None
                        ),
                        "rule": value["rule"],
                        "confidence": value["confidence"],
                        "explanation": value.get("explanation"),
                    }
                )

            duration_fields = (
                (
                    "avg_ms",
                    "average_duration_ms",
                    "per_call_average",
                ),
                (
                    "avg_duration_ms",
                    "average_duration_ms",
                    "per_call_average",
                ),
                (
                    "total_duration_ms",
                    "duration_ms",
                    "aggregate",
                ),
                (
                    "duration_ms",
                    "duration_ms",
                    "per_observation",
                ),
                (
                    "duration_ns",
                    "duration_ms",
                    "aggregate_or_observation",
                ),
            )
            for (
                source_field,
                metric,
                aggregation,
            ) in duration_fields:
                raw_value = value.get(source_field)
                if (
                    not isinstance(raw_value, (int, float))
                    or raw_value <= 0
                ):
                    continue
                converted = (
                    raw_value / 1_000_000
                    if source_field == "duration_ns"
                    else raw_value
                )
                if (
                    source_field == "duration_ns"
                    and "call_count" not in value
                ):
                    aggregation = "per_observation"
                measurements.append(
                    {
                        "evidence_id": evidence_id,
                        "worker_pid": (
                            str(local_pid)
                            if local_pid is not None
                            else None
                        ),
                        "component": component,
                        "scope": _measurement_scope(
                            value, path, component
                        ),
                        "subject": subject or path,
                        "metric": metric,
                        "value": converted,
                        "unit": "ms",
                        "aggregation": aggregation,
                        "source_field": source_field,
                    }
                )

            outcome_id = value.get(
                "outcome_id",
                value.get(
                    "request_trace_id", value.get("request_id")
                ),
            )
            outcome_duration = value.get(
                "outcome_duration_ms",
                value.get("request_duration_ms"),
            )
            if (
                outcome_id
                and isinstance(outcome_duration, (int, float))
                and isinstance(
                    value.get("component_duration_ms"),
                    (int, float),
                )
            ):
                outcome_correlations.append(
                    {
                        "worker_pid": (
                            str(local_pid)
                            if local_pid is not None
                            else None
                        ),
                        "outcome_id": outcome_id,
                        "outcome_duration_ms": outcome_duration,
                        "component_duration_ms": value[
                            "component_duration_ms"
                        ],
                        "component": value.get(
                            "component", component
                        ),
                    }
                )

            for key, nested in value.items():
                walk(nested, f"{path}.{key}", local_pid)
        elif isinstance(value, list):
            for index, nested in enumerate(value):
                walk(nested, f"{path}[{index}]", worker_pid)

    walk(
        item.get("result"),
        str(item.get("tool", "")),
        default_pid,
    )
    return {
        "measurements": measurements,
        "rule_matches": rule_matches,
        "outcome_correlations": outcome_correlations,
    }


def _measurement_scope(
    value: dict[str, Any], path: str, component: str
) -> str:
    """Classify a normalized measurement as outcome or component scope.

    Explicit scope metadata takes precedence. Known request/path shapes remain
    supported for existing tool payloads that predate scope metadata.

    Returns
    -------
    str
        ``"outcome"``, ``"component"``, or ``"unknown"``.
    """
    explicit_scope = value.get(
        "measurement_scope", value.get("scope")
    )
    if isinstance(explicit_scope, str):
        normalized = explicit_scope.casefold()
        if normalized in {
            "request",
            "route",
            "endpoint",
            "response",
            "outcome",
        }:
            return "outcome"
        if normalized in {"component", "dependency", "service"}:
            return "component"
    normalized_path = path.casefold()
    subject = str(
        value.get("node", value.get("id", value.get("name", "")))
    ).casefold()
    if (
        component == "request"
        or any(
            token in normalized_path
            for token in (
                "request_latency",
                "route_latency",
                "endpoint_latency",
            )
        )
        or re.match(r"^[^:]+::/[^ ]*$", subject)
    ):
        return "outcome"
    if component not in {"unknown", ""}:
        return "component"
    return "unknown"


def _numeric_literals(value: Any) -> set[float]:
    """Collect numeric values and explicit list sizes from structured data."""
    found: set[float] = set()
    if isinstance(value, bool) or value is None:
        return found
    if isinstance(value, (int, float)):
        found.add(float(value))
        return found
    if isinstance(value, dict):
        for nested in value.values():
            found.update(_numeric_literals(nested))
        return found
    if isinstance(value, list):
        found.add(float(len(value)))
        for nested in value:
            found.update(_numeric_literals(nested))
        return found
    if isinstance(value, str):
        # Ignore digits embedded in identifiers such as NPlusOneView or
        # version-like labels; validate standalone quantities in prose.
        text = re.sub(r"(?<=\d)[–—-](?=\d)", " ", value)
        for token in re.findall(
            r"(?<![A-Za-z0-9_.+-])\d+(?:,\d{3})*(?:\.\d+)?%?",
            text,
        ):
            try:
                found.add(
                    float(token.rstrip("%").replace(",", ""))
                )
            except ValueError:
                continue
    return found
