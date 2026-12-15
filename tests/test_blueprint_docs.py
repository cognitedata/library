"""Tests for Blueprint module documentation set and Markdown links."""

import re
from pathlib import Path

BLUEPRINT_DIR = Path(__file__).resolve().parent.parent / "modules" / "tools" / "apps" / "blueprint"

REQUIRED_DOCS = (
    "README.md",
    "PRD.md",
    "SPEC.md",
    "App-Brief.md",
    "CODEBASE.md",
)

REMOVED_DOCS = (
    "SETUP.md",
    "CHANGELOG.md",
    "AGENTS.md",
)

REQUIRED_README_SECTIONS = (
    "## Overview",
    "## Module Components",
    "## Deployment",
    "## Module Structure",
    "## Support",
)

MARKDOWN_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)]+)\)")


def test_doc_set_is_readme_prd_spec_brief() -> None:
    """Only the library doc set plus CODEBASE.md exist; SETUP, CHANGELOG, and AGENTS are removed."""
    missing = [name for name in REQUIRED_DOCS if not (BLUEPRINT_DIR / name).is_file()]
    assert missing == []

    still_present = [name for name in REMOVED_DOCS if (BLUEPRINT_DIR / name).exists()]
    assert still_present == []


def test_docs_have_no_dangling_links() -> None:
    """Relative Markdown links in module docs resolve, and README.md has CONTRIBUTING sections in order."""
    readme_text = (BLUEPRINT_DIR / "README.md").read_text(encoding="utf-8")
    positions = [readme_text.find(heading) for heading in REQUIRED_README_SECTIONS]
    assert all(pos >= 0 for pos in positions), f"Missing required README sections: {REQUIRED_README_SECTIONS}"
    assert positions == sorted(positions), "README sections are not in CONTRIBUTING order"

    dangling: list[str] = []
    for doc_name in REQUIRED_DOCS:
        doc_path = BLUEPRINT_DIR / doc_name
        if not doc_path.is_file():
            continue
        text = doc_path.read_text(encoding="utf-8")
        for match in MARKDOWN_LINK_RE.finditer(text):
            raw_target = match.group(1).strip().split()[0]
            if raw_target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            target_path = raw_target.split("#", maxsplit=1)[0]
            if not target_path:
                continue
            resolved = (doc_path.parent / target_path).resolve()
            if not resolved.exists():
                dangling.append(f"{doc_name}: {raw_target}")

    assert dangling == [], f"Dangling relative Markdown links: {dangling}"


def test_readme_documents_config_node_and_migration() -> None:
    """README documents the blueprint_config node, instance space, and migration from app.json."""
    readme_text = (BLUEPRINT_DIR / "README.md").read_text(encoding="utf-8")
    assert "blueprint_config" in readme_text
    assert "inst_blueprint_app_config" in readme_text
    assert "Migration from `app.json`" in readme_text
