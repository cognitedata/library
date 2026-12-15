import hashlib
import re
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

BLUEPRINT_ROOT = Path(__file__).resolve().parent.parent / "modules" / "tools" / "apps" / "blueprint"
DATA_MODELING_DIR = BLUEPRINT_ROOT / "data_modeling"
DEFAULT_CONFIG_PATH = BLUEPRINT_ROOT / "default.config.yaml"

SCHEMA_SPACE = "dm_sol_blueprint_app"
INSTANCE_SPACE = "inst_blueprint_app_config"
CONTAINER_ID = "BlueprintConfig"
VIEW_ID = "BlueprintConfig"
DATA_MODEL_ID = "BlueprintConfig_SOL"
NODE_ID = "blueprint_config"

VARIABLE_PATTERN = re.compile(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}")

EXPECTED_PREEXISTING_HASHES: dict[str, str] = {
    "BlueprintAppDataModel.datamodel.yaml": "29e1bce9d73231327306c58ac8e3f123ccc2230ee141aab0ebaba455a6a89873",
    "containers/AccessRight.container.yaml": "ab586cdf56d44a958e5e89e5c58b76716cf9c6adcd32fb620eb83a18a9a888f9",
    "containers/AppSettings.container.yaml": "a735f20271de252355e01f2694a7bc5b57f88feffc4f2e53e28441abc56e01cf",
    "containers/BackgroundFile.container.yaml": "f2a1dd1f04b72d438c310396acb993e81b6092b95d30e15a5ac4b8564a95086d",
    "containers/BlueprintComment.container.yaml": "d2833be63b8c6a85333110b0605a2ed568ec6ed8ff9bd6674bc48164b6ba4548",
    "containers/BlueprintReport.container.yaml": "1976bc6c1cf37d1d00ced328a15bd818878e575e9e35865ebc393a50a7cfed1a",
    "containers/BlueprintRule.container.yaml": "374d2967e734445da32dc07c01c61e5d6c15145d19f85c4207145415ae87cfa0",
    "containers/BlueprintRuleBinding.container.yaml": (
        "ae96b78c93c9d064b70f500dc329f616f2ca5429037ae43c8b77ef7db6db4b5d"
    ),
    "containers/BlueprintRuleBundle.container.yaml": "8e62dfddae836342c82a985644644a9056da86b5bf23c4352dc4d086d45e8adc",
    "containers/BlueprintRuleBundleConfig.container.yaml": (
        "654ad3ca1ff69a1f70d1e76928c9c9674b4ab14fedfeaf9c0bca08a71f641dc6"
    ),
    "containers/BlueprintRuleGroup.container.yaml": "dc34f9828f6492f2fc86f4a4002256a56bbb104d5c1225437ced8a648d5169da",
    "containers/BlueprintRuleGroupConfig.container.yaml": (
        "5958774d626e6de2b42cc5d03cabc5f650c6c188f68fcf7514e97d1928712c50"
    ),
    "containers/BlueprintRuleOutput.container.yaml": "e86523907aee99352716a8ddaaa309f12e8f6b50064fdf4203aa1f758a47c7d5",
    "containers/BlueprintRuleSet.container.yaml": "e8bb4579c7f46afdede13e679e1169dd28b562e65ced40a2ce48ae34d7376111",
    "containers/BlueprintSheetCopy.container.yaml": "dde485a53433c743c0522675b1c13d761c729b44f84330051096f3c0ebe1c199",
    "containers/CanvasShape.container.yaml": "a5c7975b715c0379fe0ad3016fc7d353d5c9e1a2e52f0134f89923ed9268e36c",
    "containers/CanvasShapeAttribute.container.yaml": (
        "0f011a32096f252aa245a0d03941d5ac245ea4dec8bd7c902db4d1d325ffb675"
    ),
    "containers/DigitalBlueprint.container.yaml": "fab9616f396ef4d7f8aa7cdc6cbd3cf6d4a6a967bf30b331a4db057ef52814b5",
    "containers/SmartTag.container.yaml": "5c973d7b848d282869d37c7a2ef6e570dbe547ee860c9d8050f0b7d2a816924e",
    "edge_types.node.yaml": "9554f6575cea30165518cb4ebd7745cbaf22f8565cc657ff5b3bde0759ad1563",
    "sp_blueprint_datamodel.space.yaml": "68f38f5281499538ba865cba9c36ab44bcd6145e3d07f10655e5f3bb9f7f5620",
    "views/AccessRight.view.yaml": "901ae5b2ca9e0e96fa564b2ab0ed2ba7ad06b95967ede5e0ee9b5dcc1a50b62e",
    "views/AppSettings.v3.view.yaml": "e820744a620d240b6f2aa75c233f4f53b64034d54d9bb031f313ed69fb7598b8",
    "views/AppSettings.view.yaml": "12d161225a1cd3992b296d895c8e9b40707993219eda492501731a66cce78cb1",
    "views/BackgroundFile.view.yaml": "34226d976262d8d06c17449d7f6dbea72f5f9dde8a410df6ccbc6683ac9131a5",
    "views/BlueprintComment.v4.view.yaml": "66d412af38d85311e9ed1b9996b7bc0311cd5196c28beff0363ab02cd1a6cefe",
    "views/BlueprintComment.view.yaml": "530ca2de79c2a69dc3c6d9687b102bedd26705981b1b2f677a8a2cfdab1ec536",
    "views/BlueprintReport.view.yaml": "39dea925f20d764a3f4479d48e536ce74fa80fe13403f00778038e6428b3e4db",
    "views/BlueprintRule.view.yaml": "75524330fe9e2e233e968a3377616e8c937fe0553149914a33a1907d48c5ef1a",
    "views/BlueprintRuleBinding.view.yaml": "ee6aef21f740865443e2a2d392b730a71d905c044097f6223a8e49901b2d4d1e",
    "views/BlueprintRuleBundle.view.yaml": "4b8ee8a90f8d43e025df0c26b63c6b5dd6e80b59b612e60dfcacabff2b0d49e6",
    "views/BlueprintRuleBundleConfig.view.yaml": "6998b82d7db6b676736b3299fc4399810ec26522bcf7d5028367121c792017ad",
    "views/BlueprintRuleGroup.view.yaml": "e8f7be8a344068adab6ea9ed763ce935901840504a6402b65ad9e33030018836",
    "views/BlueprintRuleGroupConfig.view.yaml": "27f5526e920cd4b02b63971672cc46bc278f4ee4a7cbf07966602167072229ca",
    "views/BlueprintRuleOutput.view.yaml": "668190307b396c469db2e6cc682eb501af85eed14bc2ace2e2cc7f7a3952ce2c",
    "views/BlueprintRuleSet.view.yaml": "a6ec281fb58fdaa744f1e72645f718f7ac5b1dcbd17ee3aad727ba2672a91b34",
    "views/BlueprintSheetCopy.view.yaml": "abf963207142c1c9df1f0462bb278772ba76c1f2b855f3c2ffc8e4306e993170",
    "views/BlueprintUser.view.yaml": "932257bd6a01a58e36996bb30fe05644628908b7f23df1f263f9440b6a27eaf5",
    "views/CanvasShape.view.yaml": "2bc130cdf837937f9e5f822ee7e04b64f4eecb278b89d9c9b572e1fef429ca0e",
    "views/CanvasShapeAttribute.view.yaml": "f06593ffad76dd27ffd2a91c340876b0b616e7ea44f502434985d098cbf09947",
    "views/DigitalBlueprint.view.yaml": "a89e3124c741e58a65758a03e9bf830f59229fe2da53023344941b784da56520",
    "views/SmartTag.view.yaml": "b1c74db3df58f5e16e198be51e88d0c11d4d9e37f8ee078f9c260afe1c409262",
}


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


def test_config_resources_exist() -> None:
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
    defaults = _load_defaults()
    yaml_files = [
        DATA_MODELING_DIR / f"{CONTAINER_ID}.Container.yaml",
        DATA_MODELING_DIR / f"{VIEW_ID}.View.yaml",
        DATA_MODELING_DIR / f"{DATA_MODEL_ID}.DataModel.yaml",
        DATA_MODELING_DIR / f"{SCHEMA_SPACE}.Space.yaml",
        DATA_MODELING_DIR / f"{INSTANCE_SPACE}.Space.yaml",
        DATA_MODELING_DIR / f"{NODE_ID}.Node.yaml",
        *sorted((BLUEPRINT_ROOT / "agents").glob("*.yaml")),
        *sorted((BLUEPRINT_ROOT / "auth").glob("*.yaml")),
    ]
    undefined: list[str] = []
    for path in yaml_files:
        text = path.read_text(encoding="utf-8")
        for var in VARIABLE_PATTERN.findall(text):
            if var not in defaults:
                undefined.append(f"{path.name}: {var}")
    assert undefined == [], f"Undefined Toolkit variables: {undefined}"


def test_node_properties_exist_on_container() -> None:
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
    for rel_path, expected_hash in EXPECTED_PREEXISTING_HASHES.items():
        full_path = DATA_MODELING_DIR / rel_path
        assert full_path.is_file(), f"Missing pre-existing file: {rel_path}"
        actual_hash = hashlib.sha256(full_path.read_bytes()).hexdigest()
        assert actual_hash == expected_hash, f"Pre-existing file modified: {rel_path}"
