# OriginTracer agent skills

Each skill lives in `skills/<skill-name>/SKILL.md` with concise YAML
frontmatter (`name` and `description`). Tool skills may also declare the exact
Python tool name in `tool`.

Python keeps control of graph flow and progressive disclosure. The graph loads
only the named section from stage skills, and tool profiles select tool
guidance when relevant. The Markdown sections contain model-facing operating
instructions; Python remains authoritative for state transitions, typed tool
schemas, worker scoping, evidence validation, and action approval.

Keep activation descriptions short and specific so the skill list is easy to
scan in GitHub. Add supporting files only when a skill needs them.
