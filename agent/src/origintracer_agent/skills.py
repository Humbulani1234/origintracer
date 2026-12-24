from __future__ import annotations

from importlib.resources import files


def load_skill_section(skill_name: str, section: str) -> str:
    """Load one instruction section from an installed OriginTracer skill."""

    if (
        "/" in skill_name
        or "\\" in skill_name
        or ".." in skill_name
    ):
        raise ValueError(
            "Skill names must be simple resource names."
        )
    skill_directory = _skill_directory(skill_name)
    resource = files("origintracer_agent").joinpath(
        "skills", skill_directory, "SKILL.md"
    )
    content = resource.read_text(encoding="utf-8")
    return _read_section(content, skill_name, section)


def _skill_directory(skill_name: str) -> str:
    """Resolve stable graph/tool aliases to a standard skill directory."""
    stage_aliases = {
        "assessment": "origintracer-assessment",
        "interaction": "origintracer-interaction",
        "planning": "origintracer-planning",
        "research": "origintracer-research",
    }
    return stage_aliases.get(
        skill_name, skill_name.replace("_", "-")
    )


def _read_section(
    content: str, skill_name: str, section: str
) -> str:
    """Return a Markdown section marked with the skill-section convention."""
    heading = f"## skill-section: {section}"
    lines = content.splitlines()
    try:
        start = (
            next(
                index
                for index, line in enumerate(lines)
                if line.strip() == heading
            )
            + 1
        )
    except StopIteration as exc:
        raise ValueError(
            f"Skill {skill_name!r} has no {section!r} section."
        ) from exc
    end = next(
        (
            index
            for index in range(start, len(lines))
            if lines[index].startswith("## skill-section: ")
        ),
        len(lines),
    )
    value = "\n".join(lines[start:end]).strip()
    if not value:
        raise ValueError(
            f"Skill {skill_name!r} has an empty {section!r} section."
        )
    return value
