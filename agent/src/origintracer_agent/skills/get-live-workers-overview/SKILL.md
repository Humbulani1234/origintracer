---
name: get-live-workers-overview
description: Use for read-only inspection of all recently reporting worker instances.
tool: get_live_workers_overview
---

# Get Live Workers Overview

## skill-section: assessment

get_live_workers_overview reports independently scoped stored status, snapshot, graph, and causal-rule data for each process with a fresh uploader heartbeat. Report worker IDs accurately, identify graph truncation, and treat rules and topology as patterns rather than proof of risk impact or root cause. Distinguish an empty result from an error. Keep every status, graph, and rule value attached to its PID; never copy fields between workers. A node label alone does not establish a semantic pattern such as N+1. Do not multiply an average duration by a call count or infer per-user impact.

## skill-section: research

Use get_live_workers_overview when the plan requests all recently reporting workers. Its trusted backend inventory selects process instances with fresh runtime heartbeats, then the tool inspects each returned worker. Do not pass a PID or make separate selected-worker reads for this all-worker scope.
