---
name: get-worker-hotspots
description: Use when interpreting graph node call-frequency rankings.
tool: get_worker_hotspots
---

# Get Worker Hotspots

## skill-section: assessment

get_worker_hotspots ranks graph nodes by call_count. Its avg_duration_ms values are context only and do not determine the ranking. High call frequency alone does not establish request-level latency impact.
