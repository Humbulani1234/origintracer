---
name: get-worker-database-hotspots
description: Use when interpreting database query hotspot rankings.
tool: get_worker_database_hotspots
---

# Get Worker Database Hotspots

## skill-section: assessment

get_worker_database_hotspots ranks database nodes by avg_duration_ms. total_duration_ms is aggregated across call_count observations; it is not the ranking key or one request's latency. Without a supplied baseline, do not label a query absolutely slow. This ranking alone does not establish request-level impact.
