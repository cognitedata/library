"""Module, Toolkit layout, config node, scaffolding, and documentation tests for Blueprint."""

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

from tests.registry_helpers import MODULES, load_module_spec

BLUEPRINT_DIR = MODULES / "tools" / "apps" / "blueprint"
DATA_MODELING_DIR = BLUEPRINT_DIR / "data_modeling"
DEFAULT_CONFIG_PATH = BLUEPRINT_DIR / "default.config.yaml"

SCHEMA_SPACE = "dm_sol_blueprint_app"
INSTANCE_SPACE = "inst_blueprint_app_config"
CONTAINER_ID = "BlueprintConfig"
VIEW_ID = "BlueprintConfig"
DATA_MODEL_ID = "BlueprintConfig_SOL"
NODE_ID = "blueprint_config"

VARIABLE_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}")
LEGACY_PLACEHOLDER_PATTERN = re.compile(r"\{\{[A-Z][A-Z0-9_]*\}\}")
MARKDOWN_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)]+)\)")

EXPECTED_PREEXISTING_HASHES: dict[str, str] = {
    "BlueprintAppDataModel.DataModel.yaml": "29e1bce9d73231327306c58ac8e3f123ccc2230ee141aab0ebaba455a6a89873",
    "containers/AccessRight.Container.yaml": "ab586cdf56d44a958e5e89e5c58b76716cf9c6adcd32fb620eb83a18a9a888f9",
    "containers/AppSettings.Container.yaml": "a735f20271de252355e01f2694a7bc5b57f88feffc4f2e53e28441abc56e01cf",
    "containers/BackgroundFile.Container.yaml": "f2a1dd1f04b72d438c310396acb993e81b6092b95d30e15a5ac4b8564a95086d",
    "containers/BlueprintComment.Container.yaml": "d2833be63b8c6a85333110b0605a2ed568ec6ed8ff9bd6674bc48164b6ba4548",
    "containers/BlueprintReport.Container.yaml": "1976bc6c1cf37d1d00ced328a15bd818878e575e9e35865ebc393a50a7cfed1a",
    "containers/BlueprintRule.Container.yaml": "374d2967e734445da32dc07c01c61e5d6c15145d19f85c4207145415ae87cfa0",
    "containers/BlueprintRuleBinding.Container.yaml": (
        "ae96b78c93c9d064b70f500dc329f616f2ca5429037ae43c8b77ef7db6db4b5d"
    ),
    "containers/BlueprintRuleBundle.Container.yaml": "8e62dfddae836342c82a985644644a9056da86b5bf23c4352dc4d086d45e8adc",
    "containers/BlueprintRuleBundleConfig.Container.yaml": (
        "654ad3ca1ff69a1f70d1e76928c9c9674b4ab14fedfeaf9c0bca08a71f641dc6"
    ),
    "containers/BlueprintRuleGroup.Container.yaml": "dc34f9828f6492f2fc86f4a4002256a56bbb104d5c1225437ced8a648d5169da",
    "containers/BlueprintRuleGroupConfig.Container.yaml": (
        "5958774d626e6de2b42cc5d03cabc5f650c6c188f68fcf7514e97d1928712c50"
    ),
    "containers/BlueprintRuleOutput.Container.yaml": "e86523907aee99352716a8ddaaa309f12e8f6b50064fdf4203aa1f758a47c7d5",
    "containers/BlueprintRuleSet.Container.yaml": "e8bb4579c7f46afdede13e679e1169dd28b562e65ced40a2ce48ae34d7376111",
    "containers/BlueprintSheetCopy.Container.yaml": "dde485a53433c743c0522675b1c13d761c729b44f84330051096f3c0ebe1c199",
    "containers/CanvasShape.Container.yaml": "a5c7975b715c0379fe0ad3016fc7d353d5c9e1a2e52f0134f89923ed9268e36c",
    "containers/CanvasShapeAttribute.Container.yaml": (
        "0f011a32096f252aa245a0d03941d5ac245ea4dec8bd7c902db4d1d325ffb675"
    ),
    "containers/DigitalBlueprint.Container.yaml": "fab9616f396ef4d7f8aa7cdc6cbd3cf6d4a6a967bf30b331a4db057ef52814b5",
    "containers/SmartTag.Container.yaml": "5c973d7b848d282869d37c7a2ef6e570dbe547ee860c9d8050f0b7d2a816924e",
    "edge_types.Node.yaml": "9554f6575cea30165518cb4ebd7745cbaf22f8565cc657ff5b3bde0759ad1563",
    "sp_blueprint_datamodel.Space.yaml": "68f38f5281499538ba865cba9c36ab44bcd6145e3d07f10655e5f3bb9f7f5620",
    "views/AccessRight.View.yaml": "901ae5b2ca9e0e96fa564b2ab0ed2ba7ad06b95967ede5e0ee9b5dcc1a50b62e",
    "views/AppSettings.v3.View.yaml": "e820744a620d240b6f2aa75c233f4f53b64034d54d9bb031f313ed69fb7598b8",
    "views/AppSettings.View.yaml": "12d161225a1cd3992b296d895c8e9b40707993219eda492501731a66cce78cb1",
    "views/BackgroundFile.View.yaml": "34226d976262d8d06c17449d7f6dbea72f5f9dde8a410df6ccbc6683ac9131a5",
    "views/BlueprintComment.v4.View.yaml": "66d412af38d85311e9ed1b9996b7bc0311cd5196c28beff0363ab02cd1a6cefe",
    "views/BlueprintComment.View.yaml": "530ca2de79c2a69dc3c6d9687b102bedd26705981b1b2f677a8a2cfdab1ec536",
    "views/BlueprintReport.View.yaml": "39dea925f20d764a3f4479d48e536ce74fa80fe13403f00778038e6428b3e4db",
    "views/BlueprintRule.View.yaml": "75524330fe9e2e233e968a3377616e8c937fe0553149914a33a1907d48c5ef1a",
    "views/BlueprintRuleBinding.View.yaml": "ee6aef21f740865443e2a2d392b730a71d905c044097f6223a8e49901b2d4d1e",
    "views/BlueprintRuleBundle.View.yaml": "4b8ee8a90f8d43e025df0c26b63c6b5dd6e80b59b612e60dfcacabff2b0d49e6",
    "views/BlueprintRuleBundleConfig.View.yaml": "6998b82d7db6b676736b3299fc4399810ec26522bcf7d5028367121c792017ad",
    "views/BlueprintRuleGroup.View.yaml": "e8f7be8a344068adab6ea9ed763ce935901840504a6402b65ad9e33030018836",
    "views/BlueprintRuleGroupConfig.View.yaml": "27f5526e920cd4b02b63971672cc46bc278f4ee4a7cbf07966602167072229ca",
    "views/BlueprintRuleOutput.View.yaml": "668190307b396c469db2e6cc682eb501af85eed14bc2ace2e2cc7f7a3952ce2c",
    "views/BlueprintRuleSet.View.yaml": "a6ec281fb58fdaa744f1e72645f718f7ac5b1dcbd17ee3aad727ba2672a91b34",
    "views/BlueprintSheetCopy.View.yaml": "abf963207142c1c9df1f0462bb278772ba76c1f2b855f3c2ffc8e4306e993170",
    "views/BlueprintUser.View.yaml": "932257bd6a01a58e36996bb30fe05644628908b7f23df1f263f9440b6a27eaf5",
    "views/CanvasShape.View.yaml": "2bc130cdf837937f9e5f822ee7e04b64f4eecb278b89d9c9b572e1fef429ca0e",
    "views/CanvasShapeAttribute.View.yaml": "f06593ffad76dd27ffd2a91c340876b0b616e7ea44f502434985d098cbf09947",
    "views/DigitalBlueprint.View.yaml": "a89e3124c741e58a65758a03e9bf830f59229fe2da53023344941b784da56520",
    "views/SmartTag.View.yaml": "b1c74db3df58f5e16e198be51e88d0c11d4d9e37f8ee078f9c260afe1c409262",
}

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

DELETED_DEPLOY_SCRIPTS = (
    "scripts/app-cli.mjs",
    "scripts/lib/app-cli.mjs",
    "scripts/lib/app-cli.test.mjs",
    "scripts/lib/app-cli-guard.test.mjs",
    "scripts/lib/app-identity.mjs",
    "scripts/lib/app-identity.d.mts",
    "scripts/lib/app-identity.test.mjs",
    "scripts/lib/deploy-app.mjs",
    "scripts/lib/deploy-app.test.mjs",
    "scripts/lib/deploy-auth.mjs",
    "scripts/lib/deploy-utils.mjs",
    "scripts/lib/deploy-utils.test.mjs",
    "scripts/lib/fusion-dev-url.mjs",
    "scripts/lib/fusion-dev-url.d.mts",
    "scripts/lib/fusion-dev-url.test.mjs",
    "scripts/lib/http-api-error.mjs",
    "scripts/lib/http-api-error.test.mjs",
    "scripts/lib/project-overrides.mjs",
    "scripts/lib/project-overrides.test.mjs",
)

FORBIDDEN_GITIGNORE_ENTRIES = (
    "blueprint-agent.Agent.yaml",
    "blueprint-access-groups.Group.yaml",
    "plans/",
    "PROJECT_LEARNINGS.md",
    "REGRESSION_LOCKS.md",
)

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

STALE_DOC_TERMS = (
    "projectOverrides",
    "customerConfig",
    "dataModelSettings",
    "customer/",
    "npm run app",
    "app-cli",
    "test:scripts",
    "deploy-app",
    ".container.yaml",
    ".view.yaml",
    "tenantId",
)

REQUIRED_SPEC_SECTIONS = (
    "## Overview",
    "## Personas",
    "## Out of scope",
    "## User scenarios and testing",
    "## Edge cases",
    "## Functional requirements",
    "## CDF data",
    "## Constraints",
    "## Success criteria",
)


# ---------------------------------------------------------------------------
# Typed models and loaders
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DefaultConfigKeys:
    """Set of Toolkit variable names defined in default.config.yaml."""

    keys: frozenset[str]


class SpaceYaml(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    name: str
    description: str


class ContainerYaml(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    external_id: str = Field(alias="externalId")
    used_for: str = Field(alias="usedFor")
    properties: dict[str, object]


class ViewYaml(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    external_id: str = Field(alias="externalId")
    version: str
    properties: dict[str, object]


class DataModelViewRef(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    external_id: str = Field(alias="externalId")
    version: str


class DataModelYaml(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    external_id: str = Field(alias="externalId")
    version: str
    views: list[DataModelViewRef]


class NodeSource(BaseModel):
    model_config = ConfigDict(extra="allow")
    properties: dict[str, object]


class NodeYaml(BaseModel):
    model_config = ConfigDict(extra="allow")
    space: str
    external_id: str = Field(alias="externalId")
    sources: list[NodeSource]


class DeploymentEntry(BaseModel):
    """Subset of an app.json deployment entry checked for placeholder values."""

    org: str | None = None
    project: str | None = None
    base_url: str | None = Field(default=None, alias="baseUrl")
    tenant_id: str | None = Field(default=None, alias="tenantId")


class BlueprintAppConfig(BaseModel):
    """Typed subset of modules/tools/apps/blueprint/app.json."""

    deployments: list[DeploymentEntry] = []


class PackageJsonSubset(BaseModel):
    """Typed subset of package.json."""

    scripts: dict[str, str] = {}
    dev_dependencies: dict[str, str] = Field(default_factory=dict, alias="devDependencies")


class SiblingDeployment(BaseModel):
    """Exact deployment entry shape matching sibling apps."""

    model_config = ConfigDict(extra="forbid")
    org: str
    project: str
    base_url: str = Field(alias="baseUrl")
    deploy_client_id: str = Field(alias="deployClientId")
    deploy_secret_name: str = Field(alias="deploySecretName")


class SiblingAppJson(BaseModel):
    """Exact app.json shape matching sibling apps."""

    model_config = ConfigDict(extra="forbid")
    name: str
    description: str
    external_id: str = Field(alias="externalId")
    version_tag: str = Field(alias="versionTag")
    infra: str
    deployments: list[SiblingDeployment]


def _load_yaml(path: Path) -> object:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _render_yaml_with_defaults(path: Path, defaults: dict[str, object]) -> object:
    raw = path.read_text(encoding="utf-8")

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in defaults:
            return match.group(0)
        return str(defaults[key])

    rendered = VARIABLE_PATTERN.sub(_replace, raw)
    return yaml.safe_load(rendered)


def _load_defaults() -> dict[str, object]:
    data = _load_yaml(DEFAULT_CONFIG_PATH)
    assert isinstance(data, dict)
    return {str(k): v for k, v in data.items()}


def _load_default_config_keys(config_path: Path) -> DefaultConfigKeys:
    raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        return DefaultConfigKeys(keys=frozenset())
    return DefaultConfigKeys(keys=frozenset(str(key) for key in raw))


# ---------------------------------------------------------------------------
# Module manifest
# ---------------------------------------------------------------------------


def test_module_toml_matches_the_pack() -> None:
    """module.toml registers Blueprint under dp:blueprint."""
    module = load_module_spec(BLUEPRINT_DIR / "module.toml")

    assert module.id == "dp:blueprint:blueprint"
    assert module.package_id == "dp:blueprint"
    assert module.title == "Blueprint Application"


# ---------------------------------------------------------------------------
# Config node and pre-existing data model hashes
# ---------------------------------------------------------------------------


def test_config_resources_exist() -> None:
    """All blueprint_config Toolkit resources exist with expected identifiers."""
    schema_space = SpaceYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{SCHEMA_SPACE}.Space.yaml"))
    assert schema_space.space == SCHEMA_SPACE

    instance_space = SpaceYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{INSTANCE_SPACE}.Space.yaml"))
    assert instance_space.space == INSTANCE_SPACE

    container = ContainerYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{CONTAINER_ID}.Container.yaml"))
    assert container.space == SCHEMA_SPACE
    assert container.external_id == CONTAINER_ID
    assert container.used_for == "node"

    view = ViewYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{VIEW_ID}.View.yaml"))
    assert view.space == SCHEMA_SPACE
    assert view.external_id == VIEW_ID

    data_model = DataModelYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{DATA_MODEL_ID}.DataModel.yaml"))
    assert data_model.space == SCHEMA_SPACE
    assert data_model.external_id == DATA_MODEL_ID
    assert any(v.space == SCHEMA_SPACE and v.external_id == VIEW_ID for v in data_model.views)

    defaults = _load_defaults()
    node = NodeYaml.model_validate(_render_yaml_with_defaults(DATA_MODELING_DIR / f"{NODE_ID}.Node.yaml", defaults))
    assert node.space == INSTANCE_SPACE
    assert node.external_id == NODE_ID


def test_every_variable_is_defined() -> None:
    """Every Toolkit variable referenced in config, agent, and auth YAML is defined in default.config.yaml."""
    defaults = _load_defaults()
    yaml_files = [
        DATA_MODELING_DIR / f"{CONTAINER_ID}.Container.yaml",
        DATA_MODELING_DIR / f"{VIEW_ID}.View.yaml",
        DATA_MODELING_DIR / f"{DATA_MODEL_ID}.DataModel.yaml",
        DATA_MODELING_DIR / f"{SCHEMA_SPACE}.Space.yaml",
        DATA_MODELING_DIR / f"{INSTANCE_SPACE}.Space.yaml",
        DATA_MODELING_DIR / f"{NODE_ID}.Node.yaml",
        *sorted((BLUEPRINT_DIR / "agents").glob("*.yaml")),
        *sorted((BLUEPRINT_DIR / "auth").glob("*.yaml")),
    ]
    undefined: list[str] = []
    for path in yaml_files:
        text = path.read_text(encoding="utf-8")
        for var in VARIABLE_PATTERN.findall(text):
            if var not in defaults:
                undefined.append(f"{path.name}: {var}")
    assert undefined == [], f"Undefined Toolkit variables: {undefined}"


def test_node_properties_exist_on_container() -> None:
    """blueprint_config node properties match BlueprintConfig container and view properties."""
    defaults = _load_defaults()
    container = ContainerYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{CONTAINER_ID}.Container.yaml"))
    view = ViewYaml.model_validate(_load_yaml(DATA_MODELING_DIR / f"{VIEW_ID}.View.yaml"))
    node = NodeYaml.model_validate(_render_yaml_with_defaults(DATA_MODELING_DIR / f"{NODE_ID}.Node.yaml", defaults))

    container_props = set(container.properties.keys())
    view_props = set(view.properties.keys())
    assert container_props == view_props

    assert len(node.sources) == 1
    node_props = set(node.sources[0].properties.keys())
    unknown = node_props - container_props
    assert unknown == set(), f"Node properties not on container: {sorted(unknown)}"
    missing = container_props - node_props
    assert missing == set(), f"Container properties missing from node: {sorted(missing)}"


def test_existing_data_model_files_unchanged() -> None:
    """Pre-existing data model YAML files have byte-identical content after PascalCase rename."""
    for rel_path, expected_hash in EXPECTED_PREEXISTING_HASHES.items():
        full_path = DATA_MODELING_DIR / rel_path
        assert full_path.is_file(), f"Missing pre-existing file: {rel_path}"
        actual_hash = hashlib.sha256(full_path.read_bytes()).hexdigest()
        assert actual_hash == expected_hash, f"Pre-existing file modified: {rel_path}"


# ---------------------------------------------------------------------------
# Toolkit layout
# ---------------------------------------------------------------------------


def test_resources_sit_at_module_root() -> None:
    """data_modeling, auth, and agents directories exist at module root with YAML resources."""
    for subdir in ("data_modeling", "auth", "agents"):
        folder = BLUEPRINT_DIR / subdir
        assert folder.is_dir(), f"Expected directory {folder} to exist"
        yaml_files = list(folder.rglob("*.yaml"))
        assert len(yaml_files) >= 1, f"Expected at least one *.yaml file under {folder}"


def test_no_nested_toolkit_project_remains() -> None:
    """No nested toolkit/ folder, cdf.toml, or config.*.yaml remains in the module."""
    assert not (BLUEPRINT_DIR / "toolkit").exists(), "Nested toolkit/ directory must be removed"
    cdf_tomls = list(BLUEPRINT_DIR.rglob("cdf.toml"))
    assert cdf_tomls == [], f"Unexpected cdf.toml files found: {cdf_tomls}"
    config_yamls = list(BLUEPRINT_DIR.rglob("config.*.yaml"))
    assert config_yamls == [], f"Unexpected config.*.yaml files found: {config_yamls}"


def test_agent_and_group_yaml_use_variables_defined_in_default_config() -> None:
    """Agent and auth YAML variables are all defined in default.config.yaml."""
    assert DEFAULT_CONFIG_PATH.is_file(), f"Expected {DEFAULT_CONFIG_PATH} to exist"
    config = _load_default_config_keys(DEFAULT_CONFIG_PATH)

    yaml_files = list((BLUEPRINT_DIR / "agents").rglob("*.yaml")) + list((BLUEPRINT_DIR / "auth").rglob("*.yaml"))
    assert len(yaml_files) >= 2, "Expected agent and auth YAML files"

    missing: list[str] = []
    for yaml_file in yaml_files:
        text = yaml_file.read_text(encoding="utf-8")
        for var_name in VARIABLE_PATTERN.findall(text):
            if var_name not in config.keys:
                missing.append(f"{yaml_file.relative_to(BLUEPRINT_DIR)}: {var_name}")

    assert missing == [], f"Undefined Toolkit variables referenced: {missing}"


def test_instruction_placeholders_are_resolved() -> None:
    """No legacy uppercase {{PLACEHOLDER}} tokens remain in agent YAML."""
    agent_yaml_files = list((BLUEPRINT_DIR / "agents").rglob("*.yaml"))
    assert len(agent_yaml_files) >= 1, "Expected at least one agent YAML file"

    leftovers: list[str] = []
    for yaml_file in agent_yaml_files:
        text = yaml_file.read_text(encoding="utf-8")
        for match in LEGACY_PLACEHOLDER_PATTERN.findall(text):
            leftovers.append(f"{yaml_file.relative_to(BLUEPRINT_DIR)}: {match}")

    assert leftovers == [], f"Unresolved legacy placeholders in agent YAML: {leftovers}"


def test_kind_suffixes_are_pascal_case() -> None:
    """Every YAML file under data_modeling/ uses a PascalCase kind suffix."""
    yaml_files = sorted(DATA_MODELING_DIR.rglob("*.yaml"))
    assert len(yaml_files) >= 1, f"Expected YAML files under {DATA_MODELING_DIR}"

    lowercase_suffixes = (".container.yaml", ".view.yaml", ".space.yaml", ".datamodel.yaml", ".node.yaml")
    offenders = [str(path.relative_to(BLUEPRINT_DIR)) for path in yaml_files if path.name.endswith(lowercase_suffixes)]
    assert offenders == [], f"Files under data_modeling/ using lowercase kind suffixes: {offenders}"


# ---------------------------------------------------------------------------
# Scaffolding, scripts, and repo hygiene
# ---------------------------------------------------------------------------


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
            ("baseUrl", entry.base_url),
            ("tenantId", entry.tenant_id),
        ):
            if value is None:
                continue
            is_placeholder = (
                "<" in value
                or "${" in value
                or value in {"ORG", "PROJECT", "BASE_URL", "TENANT_ID", "https://api.cognitedata.com"}
            )
            assert is_placeholder, f"app.json deployment {field_name} looks like a real value: {value!r}"


def test_gitignore_matches_sibling_apps() -> None:
    """Blueprint .gitignore matches sibling apps and drops standalone/Python entries."""
    lines = [
        line.strip()
        for line in (BLUEPRINT_DIR / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    required = (
        ".agents/",
        ".claude/",
        ".cursor/",
        ".gemini/",
        "reviews/",
        "qa",
        "*.zip",
        ".cognite-bundles",
    )
    missing = [entry for entry in required if entry not in lines]
    assert missing == [], f"Missing required .gitignore entries: {missing}"

    forbidden = ("pnpm-lock.yaml", ".venv/", "__pycache__/", "*.py[cod]")
    present_forbidden = [entry for entry in forbidden if entry in lines]
    assert present_forbidden == [], f"Forbidden .gitignore entries still present: {present_forbidden}"


def test_index_html_names_the_app() -> None:
    """index.html description and apple-mobile-web-app-title name Blueprint."""
    html = (BLUEPRINT_DIR / "index.html").read_text(encoding="utf-8")
    assert '<meta name="description" content="Blueprint" />' in html
    assert '<meta name="apple-mobile-web-app-title" content="Blueprint" />' in html


def test_deploy_uses_the_cognite_cli() -> None:
    """package.json deploy scripts call the Cognite CLI directly and wrapper scripts are gone."""
    pkg = PackageJsonSubset.model_validate(json.loads((BLUEPRINT_DIR / "package.json").read_text(encoding="utf-8")))
    assert pkg.scripts.get("deploy") == "npx @cognite/cli@latest apps deploy --interactive"
    assert pkg.scripts.get("activate") == "npx @cognite/cli@latest apps activate --interactive"
    assert pkg.scripts.get("setup-https") == "npx @cognite/cli@latest apps setup-https"
    assert "app" not in pkg.scripts

    still_present = [rel for rel in DELETED_DEPLOY_SCRIPTS if (BLUEPRINT_DIR / rel).exists()]
    assert still_present == []


def test_app_json_matches_sibling_shape() -> None:
    """app.json has only the siblings' keys and placeholder deployment values."""
    config = SiblingAppJson.model_validate(json.loads((BLUEPRINT_DIR / "app.json").read_text(encoding="utf-8")))
    assert len(config.deployments) == 1
    dep = config.deployments[0]
    assert dep.org == "ORG"
    assert dep.project == "PROJECT"
    assert dep.base_url == "BASE_URL"
    assert dep.deploy_client_id == "CLIENT_ID"
    assert dep.deploy_secret_name == "SECRET_NAME"


def test_build_scripts_match_sibling_apps() -> None:
    """build, type-check, format, format:check match siblings and dead CSS config is absent."""
    pkg = PackageJsonSubset.model_validate(json.loads((BLUEPRINT_DIR / "package.json").read_text(encoding="utf-8")))
    assert pkg.scripts.get("build") == "node scripts/build.mjs"
    assert pkg.scripts.get("type-check") == "node scripts/build.mjs --type-check-only"
    assert pkg.scripts.get("format") == "biome format --write ."
    assert pkg.scripts.get("format:check") == "biome format ."

    for rel in ("postcss.config.js", "tailwind.config.js", "src/styles.css"):
        assert not (BLUEPRINT_DIR / rel).exists(), f"Dead file still present: {rel}"


def test_single_test_runner() -> None:
    """Only Vitest is used: scripts/lib/, src/__test-utils__/, and test:scripts are gone."""
    pkg = PackageJsonSubset.model_validate(json.loads((BLUEPRINT_DIR / "package.json").read_text(encoding="utf-8")))
    assert "test:scripts" not in pkg.scripts
    assert not (BLUEPRINT_DIR / "scripts" / "lib").exists()
    assert not (BLUEPRINT_DIR / "src" / "__test-utils__").exists()


# ---------------------------------------------------------------------------
# Documentation
# ---------------------------------------------------------------------------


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


def test_readme_sections_match_sibling_apps() -> None:
    """README ## headings are Overview, Module Components, Deployment, Module Structure, Support in order."""
    readme_text = (BLUEPRINT_DIR / "README.md").read_text(encoding="utf-8")
    h2_headings = [line.strip() for line in readme_text.splitlines() if line.startswith("## ")]
    assert h2_headings == list(REQUIRED_README_SECTIONS)


def test_docs_have_no_stale_terms() -> None:
    """README, SPEC, PRD, and CODEBASE contain no stale standalone-repo or pre-migration terms."""
    hits: list[str] = []
    for doc_name in ("README.md", "SPEC.md", "PRD.md", "CODEBASE.md"):
        text = (BLUEPRINT_DIR / doc_name).read_text(encoding="utf-8")
        for term in STALE_DOC_TERMS:
            if term in text:
                hits.append(f"{doc_name}: {term}")
    assert hits == [], f"Stale terms found in docs: {hits}"


def test_spec_uses_sibling_structure() -> None:
    """SPEC.md uses the sibling Feature Specification section structure."""
    spec_text = (BLUEPRINT_DIR / "SPEC.md").read_text(encoding="utf-8")
    positions = [spec_text.find(heading) for heading in REQUIRED_SPEC_SECTIONS]
    missing = [h for h, pos in zip(REQUIRED_SPEC_SECTIONS, positions, strict=True) if pos < 0]
    assert missing == [], f"Missing SPEC.md sections: {missing}"
    assert positions == sorted(positions), "SPEC.md sections are not in sibling order"
