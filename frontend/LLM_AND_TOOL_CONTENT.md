# LLM Content and Tool Content Capture Contract

This guide describes what an instrumented application should emit so OriginTracer’s **LLM Content** and **Tool Content** tabs explain a model run clearly. It applies to any application using OriginTracer’s LangGraph/LangChain content capture, not to IntelliOrigin alone.

## What the tabs show

- **LLM Content** shows the prompt sent to each model call and the model response, in trace order. If a model response contains tool calls but no normal text, the view shows the requested tool names and arguments.
- **Tool Content** shows each tool’s input, output, and captured error as separate trace entries.
- Both views group entries by trace/run and show the model or tool name, timing, and capture status. Keep each model call and tool call as its own instrumented span; do not combine an entire run into one manually assembled entry.

The capture is opt-in. Set `ORIGINTRACER_CAPTURE_LLM_CONTENT=1` and/or `ORIGINTRACER_CAPTURE_TOOL_CONTENT=1` in the instrumented process before it starts. The two switches are independent. Previews are bounded (4,000 characters by default, configurable up to 50,000) and the view marks truncated entries. Content is not backfilled for runs emitted before capture was enabled.

## LLM Content: what to send

Capture the actual messages supplied to the model, preserving their order and roles, followed by the response returned by the model. Use the framework’s callback integration so OriginTracer can associate each entry with its trace and parent span.

Make prompts readable as text:

- Keep system, developer, user, and assistant/tool messages distinguishable.
- Label stages with a useful model/run name, such as `Request Router` or `Project Summary Planner`, instead of a generic name when the framework allows it.
- When a prompt includes structured input, serialize it once as valid JSON with indentation and include it in a clearly labelled JSON block. Do not JSON-encode an already encoded JSON string; that creates escaped quotes and slashes that obscure the actual values.
- Avoid placing a JSON response-shape example beside the JSON input in the same prompt: the content view can then see multiple embedded JSON blocks and lose its structured presentation. Describe expected response fields in prose or rely on the model schema. If multiple structured inputs are needed, combine them into one named JSON object and state which fields are evidence and which are reference context.
- Keep the instruction text and structured input in the same captured call so the trace shows what the model actually received.
- Capture the model’s returned text or structured JSON. For a tool-call response with no text, preserve the tool-call name and arguments; the separate Tool Content entry carries the execution result.
- Do not emit private chain-of-thought, hidden reasoning, or unrelated conversation history as a substitute for the actual prompt and response.

Readable prompt example:

````text
Request Router [system]
Classify the request. Do not answer it or choose tools.

Request Router [user]
Input data (JSON):
```json
{
  "request": "What is the current project status?",
  "selected_project_available": true
}
```

Request Router [response]
{"route":"direct_fact","confidence":0.92,"reason":"The request asks for current project data."}
````

The example illustrates the content shape; do not add extra explanatory wrappers around each field if the model did not receive them.

## Tool Content: what to send

Instrument every tool execution with its real tool name and the actual input and output. Prefer one JSON object per input or result, with useful field names and normal JSON types:

```json
{
  "project_ref": "P-104",
  "work_item": "Stormwater excavation",
  "reporting_date": "2026-12-04"
}
```

```json
{
  "status": "ok",
  "records_found": 3,
  "records": [
    {"activity_id": "A100", "forecast_finish": "2026-12-18"}
  ]
}
```

For tool entries:

- Use stable names that identify the operation, not only a generic `tool` label.
- Include the identifiers and scope actually used, but do not invent IDs or add unrelated application state.
- Keep measurements, units, dates, statuses, and provenance explicit when they are part of the tool result.
- Return an explicit empty result (for example, `{"status":"ok","records":[]}`) when the tool succeeded but found nothing. Do not represent “no data” as an error.
- On failure, emit a useful safe error message that identifies the failed operation and recoverable cause. Never include credentials or secret request headers.
- Keep large results bounded and return the useful subset for the model call. OriginTracer truncates previews; it is not a replacement for application-side result shaping.

## Data shape and trace association

The LangGraph probe records these content fields in event metadata:

| Event | Content field | Meaning |
| --- | --- | --- |
| `langgraph.llm.enter` | `prompt_preview` | Prompt/messages sent to the model |
| `langgraph.llm.exit` | `response_preview` | Model response or compact summary of model-requested tools |
| `langgraph.tool.enter` | `tool_input_preview` | Tool arguments/input |
| `langgraph.tool.exit` | `tool_output_preview` | Tool result |
| `langgraph.error` from a tool | `tool_error_preview` | Tool failure text |

OriginTracer also associates each content event with worker, trace, span/parent span, name, timestamp, and available investigation metadata. Use the standard callback lifecycle so enter/exit/error events retain the same run lineage. Do not manually copy a trace ID into prompt text; trace correlation belongs in event context/metadata.

The frontend can display plain text, valid JSON, or text containing one embedded JSON object/array. It renders JSON as fields and arrays instead of exposing escaped JSON strings. Therefore, send JSON as an object or a single valid JSON serialization, not as a quoted JSON string nested inside another JSON value. Markdown fences around one labelled JSON block are supported; multiple serialized layers or malformed/truncated JSON may display as raw text.

## Privacy and capture limits

Content capture can include prompts, user-provided documents, tool arguments, and tool results. Enable it only when appropriate for the data and environment. OriginTracer redacts common API-key, bearer-token, and password forms and truncates previews, but that redaction is not comprehensive. Applications must avoid putting secrets or unnecessary personal/sensitive data into captured prompts, arguments, results, or exception messages.

Use the worker’s capture settings before startup, then select the reporting worker and the relevant trace/run in the dashboard. If capture was disabled, no LLM or tool content can be reconstructed later from ordinary event metadata.

## Group related graph runs as one investigation

An investigation can span several Agent Server runs while each run keeps its own trace ID. When an application already has a stable investigation ID, bind it to OriginTracer's context while each relevant graph node executes. The LangGraph probe copies that context onto captured LLM and tool events, allowing the content view to group separate traces under the same investigation.

Use the application's existing investigation ID. Do not generate an OriginTracer-only identifier, use a trace ID as the investigation ID, or create durable project state just to improve trace presentation. Bind context only after the application knows which investigation owns the node; reset it in `finally` so IDs cannot leak into later work. `ContextVar` propagation supports async node execution and its child tasks.

Example for a synchronous node:

```python
from functools import wraps
from origintracer.context.vars import (
    reset_investigation_id,
    set_investigation_id,
)


def grouped_by_investigation(node):
    @wraps(node)
    def wrapped(state, *args, **kwargs):
        investigation_id = state.get("investigation_id")
        if not investigation_id:
            return node(state, *args, **kwargs)
        token = set_investigation_id(str(investigation_id))
        try:
            return node(state, *args, **kwargs)
        finally:
            reset_investigation_id(token)

    return wrapped
```

For an async node, use the same bind/reset pattern around `await node(...)`. If OriginTracer is an optional dependency, import its context API lazily and leave the node unchanged when the package is unavailable. Apply the wrapper to nodes that perform model or tool work; an entry node that creates the investigation ID cannot associate its earlier events with an ID that did not yet exist.
