"""Factual summaries of structured worker tool results."""

from __future__ import annotations

import json
from typing import Any

from .limits import _MAX_EVIDENCE_TEXT_CHARS


def _json_preview(
    value: Any, limit: int = _MAX_EVIDENCE_TEXT_CHARS
) -> str:
    """Render a bounded evidence excerpt for a model prompt."""
    rendered = json.dumps(value, ensure_ascii=False, default=str)
    if len(rendered) > limit:
        return (
            rendered[:limit] + " … [evidence excerpt shortened]"
        )
    return rendered


def _trace_kind(rows: list[dict[str, Any]]) -> str:
    """Classify a trace from observed labels, without inferring causality."""
    labels = (
        " ".join(
            f"{row.get('probe', '')} {row.get('name', '')}"
            for row in rows
        )
        .casefold()
        .replace("_", ".")
    )
    if any(
        marker in labels
        for marker in (
            "request",
            "http",
            "view.enter",
            "view.exit",
            "route.enter",
            "route.exit",
        )
    ):
        return "request_lifecycle_or_activity"
    lifecycle_entities = ("worker", "process")
    lifecycle_actions = (
        "spawn",
        "create",
        "start",
        "ready",
        "exit",
        "stop",
    )
    if any(
        entity in labels for entity in lifecycle_entities
    ) and any(action in labels for action in lifecycle_actions):
        return "worker_or_process_lifecycle"
    if any(
        marker in labels
        for marker in ("task", "tick", "function", "operation")
    ):
        return "internal_activity"
    return "other_or_unspecified"


def _mapping_rows(value: Any) -> list[Any] | None:
    """Return a tool's `data` rows when the payload uses that shape."""
    if isinstance(value, dict) and isinstance(
        value.get("data"), list
    ):
        return value["data"]
    return None


def _row_text(row: Any) -> str:
    """Render a compact sample without interpreting its values."""
    if not isinstance(row, dict):
        return str(row)[:180]
    preferred = (
        "id",
        "node",
        "name",
        "service",
        "probe",
        "caller",
        "callee",
        "source",
        "target",
        "type",
        "worker_pid",
        "call_count",
        "avg_duration_ms",
        "total_duration_ms",
        "duration_ms",
        "trace_id",
        "rule",
        "label",
        "status",
        "active_requests",
        "graph_nodes",
        "graph_edges",
        "pid",
    )

    def display_key(key: str) -> str:
        """Label averages and totals with their aggregation scope."""
        if key == "avg_duration_ms":
            return "avg_duration_ms (per-call average)"
        if key == "total_duration_ms":
            count = row.get("call_count")
            scope = (
                f" across {count} calls"
                if isinstance(count, (int, float))
                else " across observed calls"
            )
            return f"total_duration_ms (aggregate{scope})"
        return key

    fields = [
        f"{display_key(key)}={str(row[key])[:180]}"
        for key in preferred
        if key in row and not isinstance(row[key], (dict, list))
    ][:6]
    if not fields:
        fields = [
            f"{display_key(key)}={str(value)[:180]}"
            for key, value in row.items()
            if not isinstance(value, (dict, list))
        ][:6]
    return ", ".join(fields) if fields else "structured row"


def _rows_text(rows: list[Any], noun: str) -> str:
    """Describe a row count and a bounded sample of its returned values."""
    sample = "; ".join(_row_text(row) for row in rows[:3])
    description = f"{len(rows)} {noun} row(s)"
    return f"{description}: {sample}" if sample else description


def _call_count_summary(
    rows: list[Any], label_key: str
) -> tuple[str | None, str | None]:
    """Return deterministic call-count range and maxima for structured rows."""
    measured = [
        row
        for row in rows
        if isinstance(row, dict)
        and isinstance(row.get("call_count"), (int, float))
        and not isinstance(row.get("call_count"), bool)
    ]
    if not measured:
        return None, None
    counts = [row["call_count"] for row in measured]
    minimum, maximum = min(counts), max(counts)
    maxima = [
        str(
            row.get(label_key)
            or row.get("id")
            or row.get("node")
            or row.get("name")
            or "unnamed"
        )
        for row in measured
        if row["call_count"] == maximum
    ]
    range_text = f"call_count range {minimum:g}–{maximum:g}"
    maximum_text = (
        f"highest call_count {maximum:g}: "
        + ", ".join(maxima[:3])
        + (
            f" and {len(maxima) - 3} more"
            if len(maxima) > 3
            else ""
        )
    )
    return range_text, maximum_text


def _graph_structure_summary(
    nodes: list[Any], edges: list[Any]
) -> str:
    """Summarize graph counts and call-count statistics without model math."""
    details = [f"{len(nodes)} node(s)", f"{len(edges)} edge(s)"]
    service_counts: dict[str, int] = {}
    service_ranges: dict[str, list[int | float]] = {}
    for row in nodes:
        if not isinstance(row, dict):
            continue
        service = str(row.get("service", "unspecified"))
        service_counts[service] = (
            service_counts.get(service, 0) + 1
        )
        count = row.get("call_count")
        if isinstance(count, (int, float)) and not isinstance(
            count, bool
        ):
            service_ranges.setdefault(service, []).append(count)
    if service_counts:
        groups = []
        for service in sorted(service_counts):
            group = (
                f"{service}: {service_counts[service]} node(s)"
            )
            counts = service_ranges.get(service, [])
            if counts:
                group += f", call_count {min(counts):g}–{max(counts):g}"
            groups.append(group)
        details.append("nodes by service: " + "; ".join(groups))
    _, max_node = _call_count_summary(nodes, "id")
    _, max_edge = _call_count_summary(
        [
            {
                **row,
                "edge_label": (
                    f"{row.get('source', '?')} -> "
                    f"{row.get('target', '?')} ({row.get('type', 'edge')})"
                ),
            }
            for row in edges
            if isinstance(row, dict)
        ],
        "edge_label",
    )
    if max_node:
        details.append("node " + max_node)
    if max_edge:
        details.append("edge " + max_edge)
    top_nodes = sorted(
        (
            row
            for row in nodes
            if isinstance(row, dict)
            and isinstance(row.get("call_count"), (int, float))
        ),
        key=lambda row: row["call_count"],
        reverse=True,
    )[:3]
    if top_nodes:
        details.append(
            "node examples: "
            + ", ".join(
                f"{row.get('id', row.get('node', 'unnamed'))} "
                f"(calls={row['call_count']})"
                for row in top_nodes
            )
        )
    top_edges = sorted(
        (
            row
            for row in edges
            if isinstance(row, dict)
            and isinstance(row.get("call_count"), (int, float))
        ),
        key=lambda row: row["call_count"],
        reverse=True,
    )[:3]
    if top_edges:
        details.append(
            "edge examples: "
            + ", ".join(
                f"{row.get('source', '?')} -> {row.get('target', '?')} "
                f"[{row.get('type', 'edge')}, calls={row['call_count']}]"
                for row in top_edges
            )
        )
    return "Worker graph structure: " + "; ".join(details)


def _graph_rows(
    result: Any,
) -> tuple[list[Any], list[Any]] | None:
    """Return complete raw graph rows when both sections are present."""
    if not isinstance(result, dict) or result.get("truncated"):
        return None
    graph = result.get("data", result)
    if not isinstance(graph, dict):
        return None
    nodes, edges = graph.get("nodes"), graph.get("edges")
    if not isinstance(nodes, list) or not isinstance(
        edges, list
    ):
        return None
    return nodes, edges


def _causal_history_summary(
    result: Any, fallback_pid: Any = None
) -> str:
    """Summarize nested rule matches from saved evaluation snapshots.

    Parameters
    ----------
    result : Any
        History snapshots or a response wrapper containing them.
    fallback_pid : Any, optional
        Worker PID attached to the history tool response.

    Returns
    -------
    str
        Compact snapshots with recorded time, worker, rules, and evidence.
    """
    payload = result
    if isinstance(payload, dict):
        payload = payload.get(
            "result", payload.get("data", payload)
        )
    if isinstance(payload, dict) and isinstance(
        payload.get("data"), list
    ):
        payload = payload["data"]
    snapshots = payload if isinstance(payload, list) else []
    if not snapshots:
        return (
            "No saved causal-rule history entries were returned"
        )
    summaries = []
    for snapshot in snapshots[:6]:
        if not isinstance(snapshot, dict):
            continue
        timestamp = snapshot.get(
            "timestamp", snapshot.get("observed_at")
        )
        worker_pid = snapshot.get("worker_pid", fallback_pid)
        prefix = []
        if timestamp is not None:
            prefix.append(f"recorded={timestamp}")
        if worker_pid is not None:
            prefix.append(f"worker_pid={worker_pid}")
        matches = snapshot.get("matches")
        if isinstance(matches, dict):
            matches = matches.get(
                "data", matches.get("matches", [])
            )
        if not isinstance(matches, list):
            matches = (
                [snapshot]
                if snapshot.get("rule")
                or snapshot.get("rule_id")
                else []
            )
        if not matches:
            summaries.append(
                ", ".join(prefix + ["no matched rules"])
            )
            continue
        for match in matches[:5]:
            if not isinstance(match, dict):
                continue
            fields = list(prefix)
            fields.append(
                "rule="
                + str(
                    match.get(
                        "rule", match.get("rule_id", "unknown")
                    )
                )
            )
            if match.get("confidence") is not None:
                fields.append(
                    f"confidence={match['confidence']}"
                )
            if match.get("explanation"):
                fields.append(
                    f"explanation={str(match['explanation'])[:180]}"
                )
            if match.get("evidence") is not None:
                fields.append(
                    "evidence="
                    + _json_preview(match["evidence"], 240)
                )
            summaries.append(", ".join(fields))
    return "Saved causal-rule history: " + (
        "; ".join(summaries)
        if summaries
        else "entries returned without structured rule matches"
    )


def _tool_result_summary(tool_name: str, result: Any) -> str:
    """Render a factual summary of a read tool's returned structure.

    Summaries preserve graph counts, representative rows, explicit duration
    fields, and preview limits while avoiding causal interpretation. They are
    used in the final report's observed-evidence section.
    """
    if tool_name == "get_live_workers_overview":
        workers = (
            result.get("workers", [])
            if isinstance(result, dict)
            else []
        )
        worker_summaries = []
        for worker in (
            workers if isinstance(workers, list) else []
        ):
            if not isinstance(worker, dict):
                continue
            status = worker.get("status")
            status = (
                status.get("data", status)
                if isinstance(status, dict)
                else status
            )
            if not isinstance(status, dict):
                status = {}
            graph = worker.get("graph")
            graph_text = "graph unavailable"
            node_text = []
            if isinstance(graph, dict):
                graph_text = f"graph={graph.get('node_count', 0)} nodes/{graph.get('edge_count', 0)} edges"
                preview_limits = []
                if graph.get("nodes_truncated"):
                    preview_limits.append(
                        f"showing {len(graph.get('nodes', []))} of {graph.get('node_count', 0)} nodes"
                    )
                if graph.get("edges_truncated"):
                    preview_limits.append(
                        f"showing {len(graph.get('edges', []))} of {graph.get('edge_count', 0)} edges"
                    )
                if preview_limits:
                    graph_text += (
                        " (preview: "
                        + "; ".join(preview_limits)
                        + ")"
                    )
                nodes = graph.get("nodes", [])
                if not isinstance(nodes, list):
                    nodes = []
                top_nodes = sorted(
                    (
                        row
                        for row in nodes
                        if isinstance(row, dict)
                    ),
                    key=lambda row: row.get("call_count", 0),
                    reverse=True,
                )[:4]
                if top_nodes:
                    node_text = [
                        f"{row.get('id', '?')} (calls={row.get('call_count', '?')}, avg_ms={row.get('avg_ms', row.get('avg_duration_ms', '?'))})"
                        for row in top_nodes
                    ]
                else:
                    node_text = []
            matches = worker.get("causal_rule_matches")
            rows = (
                matches.get("data", [])
                if isinstance(matches, dict)
                else []
            )
            match_text = []
            for row in rows if isinstance(rows, list) else []:
                if isinstance(row, dict):
                    match_text.append(
                        f"{row.get('rule')} (confidence={row.get('confidence')})"
                    )
            probes = status.get("probes_active", "unavailable")
            uptime = (
                str(status["uptime"])
                if status.get("uptime") is not None
                else f"{status.get('uptime_s', 'unavailable')}s uptime"
            )
            heartbeat = status.get("heartbeat_age_s")
            heartbeat_text = (
                f"{heartbeat}s ago"
                if heartbeat is not None
                else "unavailable"
            )
            worker_lines = [
                f"- Worker PID {worker.get('pid')}",
                f"  - Runtime: {uptime}; {status.get('active_requests', 'unavailable')} active requests; heartbeat {heartbeat_text}; online={status.get('online', 'unavailable')}",
                f"  - Active probes: {probes}",
                f"  - Graph: {graph_text}",
            ]
            if node_text:
                worker_lines.append("  - Representative nodes:")
                worker_lines.extend(
                    f"    - {node}" for node in node_text
                )
            if match_text:
                worker_lines.append("  - Matched rules:")
                worker_lines.extend(
                    f"    - {match}" for match in match_text
                )
            else:
                worker_lines.append(
                    "  - Matched rules: none returned"
                )
            if status.get("rules_active") is not None:
                worker_lines.append(
                    f"  - Active rules: {status.get('rules_active')}"
                )
            if worker.get("registered_causal_rules") is not None:
                worker_lines.append(
                    f"  - Registered causal rules: {worker.get('registered_causal_rules')}"
                )
            section_errors = [
                key
                for key, value in worker.items()
                if isinstance(value, dict) and "error" in value
            ]
            if section_errors:
                worker_lines.append(
                    f"  - Sections with errors: {', '.join(section_errors)}"
                )
            worker_summaries.append("\n".join(worker_lines))
        header = (
            f"{result.get('workers_shown', len(worker_summaries))} of "
            f"{result.get('total_live_workers', len(worker_summaries))} recently reporting worker(s) inspected"
            if isinstance(result, dict)
            else "Stored worker snapshot overview"
        )
        if isinstance(result, dict) and result.get(
            "workers_truncated"
        ):
            header += f" (worker limit {result.get('worker_limit')} reached)"
        return header + (
            ":\n" + "\n".join(worker_summaries)
            if worker_summaries
            else "; no workers returned"
        )

    if tool_name == "list_live_workers" and isinstance(
        result, dict
    ):
        workers = result.get("result", [])
        pids = [
            str(item.get("pid"))
            for item in workers
            if isinstance(item, dict)
            and item.get("pid") is not None
        ]
        return f"Currently reporting workers: {len(pids)}" + (
            f" (PIDs: {', '.join(pids)})" if pids else ""
        )

    if tool_name == "get_worker_causal_history":
        fallback_pid = (
            result.get("worker_pid")
            if isinstance(result, dict)
            else None
        )
        return _causal_history_summary(result, fallback_pid)

    if not isinstance(result, dict):
        if isinstance(result, list):
            return _rows_text(result, "item")
        return f"Returned {result!s}"

    if tool_name == "get_worker_graph":
        graph = result.get("data", result)
        if not isinstance(graph, dict):
            return "Worker graph returned without structured node and edge lists"
        nodes = graph.get("nodes")
        edges = graph.get("edges")
        if not isinstance(nodes, list) or not isinstance(
            edges, list
        ):
            if result.get("truncated"):
                return "Worker graph result was truncated before node and edge lists were available"
            return "Worker graph returned without structured node and edge lists"

        summary = _graph_structure_summary(nodes, edges)
        if result.get("truncated"):
            summary += "; tool result marked truncated"
        return summary

    if tool_name in {"get_worker_nodes", "get_worker_edges"}:
        rows = _mapping_rows(result)
        if rows is None:
            return "Graph rows were not returned in a structured list"
        noun = (
            "node" if tool_name == "get_worker_nodes" else "edge"
        )
        scope = (
            "returned preview"
            if result.get("truncated")
            else "complete list"
        )
        return (
            f"Graph {noun} {scope} ({len(rows)} row(s)): "
            + "; ".join(_row_text(row) for row in rows)
        )

    if tool_name == "get_worker_component_diagnostics":
        sections = []
        for category in (
            "service_measurements",
            "system_measurements",
        ):
            selectors = result.get(category, {})
            if not isinstance(selectors, dict):
                continue
            for selector, section in selectors.items():
                rows = _mapping_rows(section)
                if rows is None:
                    sections.append(
                        f"{category} {selector}: no rows"
                    )
                    continue
                sample = []
                for row in rows[:3]:
                    if not isinstance(row, dict):
                        continue
                    sample.append(
                        f"{row.get('node', 'unnamed')} "
                        f"(scope={row.get('measurement_scope', 'unknown')}, "
                        "avg_duration_ms (per-call average)="
                        f"{row.get('avg_duration_ms', 'not returned')}, "
                        f"call_count={row.get('call_count', 'not returned')}, "
                        "total_duration_ms (aggregate across "
                        f"{row.get('call_count', 'observed')} calls)="
                        f"{row.get('total_duration_ms', 'not returned')})"
                    )
                sections.append(
                    f"{category} {selector}: "
                    + (
                        "; ".join(sample)
                        or "no measurement rows"
                    )
                )
        event_sections = result.get("service_events", {})
        if isinstance(event_sections, dict):
            for service, section in event_sections.items():
                rows = _mapping_rows(section)
                trace_ids = (
                    section.get("trace_ids", [])
                    if isinstance(section, dict)
                    else []
                )
                sections.append(
                    f"events {service}: {len(rows or [])} sampled event(s), "
                    f"trace IDs={trace_ids}"
                )
        if result.get("shared_trace_ids"):
            sections.append(
                f"shared trace IDs={result['shared_trace_ids']}"
            )
        matches = result.get("causal_rule_matches")
        match_rows = _mapping_rows(matches)
        if match_rows is not None:
            sections.append(
                "causal_rule_matches: "
                + _rows_text(match_rows, "match")
            )
        active = result.get("worker_active_rules")
        active_rows = _mapping_rows(active)
        if active_rows is not None:
            sections.append(
                "worker_active_rules: "
                + _rows_text(active_rows, "rule")
            )
        return (
            "; ".join(sections)
            or "No component diagnostics returned"
        )

    if tool_name == "evaluate_worker_rules":
        sections = []
        match_rows = _mapping_rows(result.get("matches")) or []
        if match_rows:
            match_text = []
            for row in match_rows:
                if not isinstance(row, dict):
                    continue
                label = str(row.get("rule", "unnamed rule"))
                if row.get("confidence") is not None:
                    label += f" (reported confidence={row['confidence']})"
                if row.get("explanation"):
                    label += f": {row['explanation']}"
                rule_evidence = row.get("evidence")
                hotspots = (
                    rule_evidence.get("hotspot_queries", [])
                    if isinstance(rule_evidence, dict)
                    else []
                )
                if hotspots:
                    details = []
                    for hotspot in hotspots:
                        if not isinstance(hotspot, dict):
                            continue
                        fields = [
                            str(
                                hotspot.get(
                                    "node", "unnamed query"
                                )
                            )
                        ]
                        for key in (
                            "call_count",
                            "pct",
                            "avg_ms",
                        ):
                            if hotspot.get(key) is not None:
                                suffix = (
                                    "%"
                                    if key == "pct"
                                    else (
                                        " ms"
                                        if key == "avg_ms"
                                        else ""
                                    )
                                )
                                fields.append(
                                    f"{key}={hotspot[key]}{suffix}"
                                )
                        details.append(", ".join(fields))
                    if details:
                        label += "; hotspot rows: " + "; ".join(
                            details
                        )
                match_text.append(label)
            sections.append(
                "matches: "
                + (
                    "; ".join(match_text)
                    or "no structured match details"
                )
            )
        else:
            sections.append("matches: none returned")
        registered = _mapping_rows(
            result.get("registered_rules")
        )
        if registered is not None:
            sections.append(
                "registered_rules: "
                + _rows_text(registered, "rule")
            )
        if result.get("interpretation_limit"):
            sections.append(
                "limit: " + str(result["interpretation_limit"])
            )
        return "; ".join(sections)

    if tool_name in {
        "get_worker_trace",
        "get_worker_stitched_trace",
    }:
        trace_result = result.get("result", result)
        if not isinstance(trace_result, dict):
            return f"Trace returned {trace_result!s}"
        stages = trace_result.get("stages")
        if not isinstance(stages, list):
            stages = trace_result.get("data", [])
        if not isinstance(stages, list):
            return "Trace result contains no stage list"
        trace_id = trace_result.get(
            "trace_id", result.get("trace_id")
        )
        if tool_name == "get_worker_trace":
            timing = trace_result.get("timing") or {}
            completeness = (
                trace_result.get("trace_completeness") or {}
            )
            spans = timing.get("spans", [])
            span_summaries = []
            for span in spans:
                if not isinstance(span, dict):
                    continue
                span_label = "::".join(
                    str(span[key])
                    for key in ("service", "name")
                    if span.get(key) is not None
                ) or str(span.get("span_id", "unnamed span"))
                span_summaries.append(
                    f"{span_label}: inclusive_duration_ms="
                    f"{span.get('inclusive_duration_ms', 'not returned')}, "
                    f"self_time_ms={span.get('self_time_ms', 'not returned')}, "
                    f"self_time_scope={span.get('self_time_scope', 'not stated')}, "
                    f"timing_source={span.get('timing_source', 'not stated')}"
                )
            summary_parts = []
            trace_duration = timing.get("trace_wall_duration_ms")
            if trace_duration is not None:
                summary_parts.append(
                    f"trace_wall_duration_ms={trace_duration} "
                    f"source={timing.get('trace_wall_duration_source')}"
                )
            summary_parts.append(
                f"timed_spans={len(spans)}; "
                f"parallel_overlap_pairs="
                f"{len(timing.get('parallel_overlaps', []))}"
            )
            if trace_result.get("data_truncated"):
                summary_parts.append(
                    "trace_event_rows_truncated="
                    f"{trace_result.get('events_omitted', 'unknown')} omitted"
                )
            if completeness:
                summary_parts.append(
                    "trace_completeness="
                    f"{completeness.get('status', 'not stated')}; "
                    f"request_entry_observed="
                    f"{completeness.get('request_entry_observed', 'not stated')}; "
                    f"request_terminal_observed="
                    f"{completeness.get('request_terminal_observed', 'not stated')}; "
                    f"events_returned={completeness.get('events_returned', 'not stated')}"
                )
                lifecycle = completeness.get("lifecycle_record")
                if isinstance(lifecycle, dict):
                    summary_parts.append(
                        "lifecycle_record="
                        f"{lifecycle.get('state', 'not stated')}"
                        + (
                            f" ({lifecycle.get('reason')})"
                            if lifecycle.get("reason")
                            else ""
                        )
                    )
                capture_loss = completeness.get("capture_loss")
                if isinstance(capture_loss, dict):
                    summary_parts.append(
                        "per_trace_capture_drops="
                        f"{capture_loss.get('dropped_events', 0)}; "
                        "capture_drop_sources="
                        f"{capture_loss.get('sources', [])}"
                    )
                    worker_loss = capture_loss.get(
                        "worker_wide_loss_totals"
                    )
                    if worker_loss:
                        summary_parts.append(
                            "worker_wide_capture_loss_totals="
                            f"{worker_loss} (not trace-correlated)"
                        )
            if span_summaries:
                summary_parts.append(
                    "spans: " + "; ".join(span_summaries[:20])
                )
        stage_summaries = []
        for stage in stages:
            if not isinstance(stage, dict):
                continue
            label = (
                "/".join(
                    str(stage[key])
                    for key in ("service", "probe", "name")
                    if stage.get(key) is not None
                )
                or "unnamed stage"
            )
            duration = (
                stage.get("inter_event_gap_ms")
                if tool_name == "get_worker_trace"
                else stage.get("duration_ms")
            )
            duration_label = (
                "inter_event_gap_ms"
                if tool_name == "get_worker_trace"
                else "recorded_event_duration_ms"
            )
            duration_text = (
                f"{duration_label}={duration}"
                if isinstance(duration, (int, float))
                else f"{duration_label} not returned"
            )
            pid = stage.get("worker_pid")
            worker_text = f" worker_pid={pid}" if pid else ""
            stage_summaries.append(
                f"{label}: {duration_text}{worker_text}"
            )
        if tool_name == "get_worker_trace":
            if summary_parts:
                stage_summaries.insert(
                    0, "; ".join(summary_parts)
                )
            cumulative = timing.get(
                "cumulative_inclusive_duration_ms"
            )
            if cumulative is not None:
                stage_summaries.insert(
                    0,
                    f"cumulative_inclusive_duration_ms={cumulative}",
                )
        prefix = f"Trace {trace_id}: " if trace_id else "Trace: "
        return prefix + "; ".join(stage_summaries)

    rows = _mapping_rows(result)
    nouns = {
        "get_worker_hotspots": "ranked node",
        "get_worker_database_hotspots": "ranked database node",
        "get_worker_nodes": "node",
        "get_worker_edges": "edge",
        "get_worker_database_events": "database event",
        "get_worker_events": "event",
        "get_worker_trace": "trace stage",
        "get_worker_changes": "change",
    }
    if rows is not None:
        return _rows_text(rows, nouns.get(tool_name, "result"))

    scalar_fields = [
        f"{key}={value}"
        for key, value in result.items()
        if not isinstance(value, (dict, list))
    ][:20]
    nested_fields = []
    for key, value in result.items():
        if not isinstance(value, list):
            continue
        if all(
            not isinstance(item, (dict, list)) for item in value
        ):
            rendered = ", ".join(
                str(item) for item in value[:20]
            )
            nested_fields.append(f"{key}: {rendered or 'none'}")
        else:
            nested_fields.append(
                f"{key}: {_rows_text(value, 'item')}"
            )
    nested_fields = nested_fields[:8]
    nested_fields.extend(
        f"{key}: {_tool_result_summary('', value)}"
        for key, value in result.items()
        if isinstance(value, dict)
    )
    details = scalar_fields + nested_fields
    return (
        "; ".join(details)
        if details
        else "Structured result returned"
    )
