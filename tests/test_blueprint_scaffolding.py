"""Tests for Blueprint app scaffolding and script cleanup."""

import json
from pathlib import Path

from pydantic import BaseModel

BLUEPRINT_DIR = Path(__file__).resolve().parent.parent / "modules" / "tools" / "apps" / "blueprint"

REMOVED_PATHS = (
    "scripts/deploy-all.mjs",
    "scripts/deploy-agent.mjs",
    "scripts/lib/generate-agent-yaml.mjs",
    "scripts/lib/generate-agent-yaml.test.mjs",
    "scripts/lib/generate-access-groups-yaml.mjs",
    "scripts/lib/generate-access-groups-yaml.test.mjs",
    "scripts/lib/deploy-agent-only.mjs",
    "scripts/lib/deploy-agent-only.test.mjs",
    "scripts/lib/deploy-agents.mjs",
    "scripts/lib/deploy-agents.test.mjs",
    ".github",
    "app.json.template",
    "env.template",
)

FORBIDDEN_GITIGNORE_ENTRIES = (
    "blueprint-agent.Agent.yaml",
    "blueprint-access-groups.Group.yaml",
    "plans/",
    "PROJECT_LEARNINGS.md",
    "REGRESSION_LOCKS.md",
)


class DeploymentEntry(BaseModel):
    """Subset of an app.json deployment entry checked for placeholder values."""

    org: str | None = None
    project: str | None = None
    baseUrl: str | None = None
    tenantId: str | None = None


class BlueprintAppConfig(BaseModel):
    """Typed subset of modules/tools/apps/blueprint/app.json."""

    deployments: list[DeploymentEntry] = []


def test_removed_generators_and_ignored_outputs_are_gone() -> None:
    """Removed generator/toolkit scripts, CI, templates, and generated-file ignores are absent."""
    still_present = [rel for rel in REMOVED_PATHS if (BLUEPRINT_DIR / rel).exists()]
    assert still_present == []

    assert (BLUEPRINT_DIR / "env.example").is_file()
    assert (BLUEPRINT_DIR / ".aiignore").is_file()

    gitignore_text = (BLUEPRINT_DIR / ".gitignore").read_text(encoding="utf-8")
    leftover_ignores = [entry for entry in FORBIDDEN_GITIGNORE_ENTRIES if entry in gitignore_text]
    assert leftover_ignores == []


def test_app_json_deployments_hold_no_real_project() -> None:
    """app.json deployments contain only placeholder values, never real orgs/projects/tenants."""
    raw = json.loads((BLUEPRINT_DIR / "app.json").read_text(encoding="utf-8"))
    config = BlueprintAppConfig.model_validate(raw)

    for entry in config.deployments:
        for field_name, value in (
            ("org", entry.org),
            ("project", entry.project),
            ("baseUrl", entry.baseUrl),
            ("tenantId", entry.tenantId),
        ):
            if value is None:
                continue
            is_placeholder = (
                "<" in value
                or "${" in value
                or value in {"ORG", "PROJECT", "BASE_URL", "TENANT_ID", "https://api.cognitedata.com"}
            )
            assert is_placeholder, f"app.json deployment {field_name} looks like a real value: {value!r}"
