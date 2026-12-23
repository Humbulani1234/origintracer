---
name: get-worker-events
tool: get_worker_events
description: Conditional research or evidence-interpretation guidance for this tool.
---

# Get Worker Events

## skill-section: research

For get_worker_events, `probe` is an exact event-probe filter such as django.view.enter or request.exit. Do not pass a graph node ID or operation name as `probe`. To check which recent events relate to an operation, filter by its service only, leave `probe` empty, and inspect returned event `name`, `probe`, and trace ID fields. An empty filtered result only means that exact filter matched nothing in the retained event set.
