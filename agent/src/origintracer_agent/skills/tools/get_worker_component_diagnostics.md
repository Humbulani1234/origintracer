---
name: get-worker-component-diagnostics
tool: get_worker_component_diagnostics
description: Conditional research or evidence-interpretation guidance for this tool.
---

# Get Worker Component Diagnostics

## skill-section: assessment

get_worker_component_diagnostics reads aggregate latency rows for caller-selected exact service labels and configured system aliases, plus sampled events for selected services. It marks outcome_services as outcome scope; other rows are component scope. Shared trace IDs identify events to inspect, not proof of causal contribution. Use get_worker_trace for a relevant trace. Empty results do not prove a service is absent.

## skill-section: research

For service comparisons, pass exact service labels from the selected worker's graph. Use `systems` only for configured semantic aliases such as database. Mark a service as an outcome only when the request identifies it as the affected operation.
