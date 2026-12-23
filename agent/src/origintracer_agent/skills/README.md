# OriginTracer agent skills

Markdown files in this directory contain model-facing instructions used by the
OriginTracer investigation agent.

- Stage files contain the main prompts and optional guidance sections. Python
  decides which sections are included for a run.
- The tools directory contains argument-selection and evidence-interpretation
  guidance for individual read-only tools. Guidance is loaded only when a tool
  is planned or returns evidence.

Python remains authoritative for graph flow, state transitions, typed tool
schemas, worker scoping, evidence validation, and action approval. Tool
functions and their callable descriptions stay beside their implementations.
Edit Markdown to change interpretation instructions; edit Python to change
executable behavior or enforced boundaries.
