"""The ISA enterprise module deploys without the search module, which owns its own admin access."""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ENTERPRISE = REPO_ROOT / "modules" / "datamodels" / "isa_manufacturing_extension"
SEARCH = REPO_ROOT / "modules" / "datamodels" / "isa_manufacturing_extension_search"

SEARCH_OWNED_VARIABLES = {"search_space", "search_location_filter_external_id"}
VARIABLE = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def variables_used(path: Path) -> set[str]:
    return set(VARIABLE.findall(path.read_text(encoding="utf-8")))


def test_enterprise_groups_do_not_scope_search_resources() -> None:
    offending = {
        path.name: sorted(variables_used(path) & SEARCH_OWNED_VARIABLES)
        for path in sorted((ENTERPRISE / "auth").glob("*.Group.yaml"))
        if variables_used(path) & SEARCH_OWNED_VARIABLES
    }

    assert offending == {}


def test_enterprise_config_does_not_define_search_owned_variables() -> None:
    config_text = (ENTERPRISE / "default.config.yaml").read_text(encoding="utf-8")
    present = sorted(name for name in SEARCH_OWNED_VARIABLES if re.search(rf"^{name}\s*:", config_text, re.M))

    assert present == []


def test_search_module_grants_admin_on_its_own_resources() -> None:
    admin = (SEARCH / "auth" / "admin.Group.yaml").read_text(encoding="utf-8")

    assert variables_used(SEARCH / "auth" / "admin.Group.yaml") >= SEARCH_OWNED_VARIABLES
    assert "actions: [READ, WRITE]" in admin
    assert "{{ search_space }}" in admin
    assert "{{ search_location_filter_external_id }}" in admin
