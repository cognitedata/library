import re
from dataclasses import dataclass
from pathlib import Path

import yaml

BLUEPRINT_DIR = Path(__file__).resolve().parent.parent / "modules" / "tools" / "apps" / "blueprint"
TOOLKIT_VAR_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}")
LEGACY_PLACEHOLDER_PATTERN = re.compile(r"\{\{[A-Z][A-Z0-9_]*\}\}")


@dataclass(frozen=True)
class DefaultConfigKeys:
    keys: frozenset[str]


def _load_default_config_keys(config_path: Path) -> DefaultConfigKeys:
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        return DefaultConfigKeys(keys=frozenset())
    return DefaultConfigKeys(keys=frozenset(str(key) for key in raw))


def test_resources_sit_at_module_root() -> None:
    for subdir in ("data_modeling", "auth", "agents"):
        folder = BLUEPRINT_DIR / subdir
        assert folder.is_dir(), f"Expected directory {folder} to exist"
        yaml_files = list(folder.rglob("*.yaml"))
        assert len(yaml_files) >= 1, f"Expected at least one *.yaml file under {folder}"


def test_no_nested_toolkit_project_remains() -> None:
    assert not (BLUEPRINT_DIR / "toolkit").exists(), "Nested toolkit/ directory must be removed"
    cdf_tomls = list(BLUEPRINT_DIR.rglob("cdf.toml"))
    assert cdf_tomls == [], f"Unexpected cdf.toml files found: {cdf_tomls}"
    config_yamls = list(BLUEPRINT_DIR.rglob("config.*.yaml"))
    assert config_yamls == [], f"Unexpected config.*.yaml files found: {config_yamls}"


def test_agent_and_group_yaml_use_variables_defined_in_default_config() -> None:
    default_config_path = BLUEPRINT_DIR / "default.config.yaml"
    assert default_config_path.is_file(), f"Expected {default_config_path} to exist"
    config = _load_default_config_keys(default_config_path)

    yaml_files = list((BLUEPRINT_DIR / "agents").rglob("*.yaml")) + list((BLUEPRINT_DIR / "auth").rglob("*.yaml"))
    assert len(yaml_files) >= 2, "Expected agent and auth YAML files"

    missing: list[str] = []
    for yaml_file in yaml_files:
        text = yaml_file.read_text(encoding="utf-8")
        for var_name in TOOLKIT_VAR_PATTERN.findall(text):
            if var_name not in config.keys:
                missing.append(f"{yaml_file.relative_to(BLUEPRINT_DIR)}: {var_name}")

    assert missing == [], f"Undefined Toolkit variables referenced: {missing}"


def test_instruction_placeholders_are_resolved() -> None:
    agent_yaml_files = list((BLUEPRINT_DIR / "agents").rglob("*.yaml"))
    assert len(agent_yaml_files) >= 1, "Expected at least one agent YAML file"

    leftovers: list[str] = []
    for yaml_file in agent_yaml_files:
        text = yaml_file.read_text(encoding="utf-8")
        for match in LEGACY_PLACEHOLDER_PATTERN.findall(text):
            leftovers.append(f"{yaml_file.relative_to(BLUEPRINT_DIR)}: {match}")

    assert leftovers == [], f"Unresolved legacy placeholders in agent YAML: {leftovers}"
