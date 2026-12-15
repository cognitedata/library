"""The example run config files of the Context Quality backend (modules/dashboards/context_quality/examples).

One file for each data model Foundation offers: CogniteCore, ISA Manufacturing and CFIHOS Oil and Gas. Each is checked
against the model it names, read from this repository's own Toolkit YAML (with the module's default variables), and its
rules go through the function's own `parse_rules`, so a link or a rule that the function would refuse fails here.

CogniteCore itself is not in this repository. `CDM_RELATIONS` and `CDM_FIELDS` hold the few properties of its views
that the examples use; they were checked on a deployed project.
"""

import re
import sys
from pathlib import Path

import pytest
import yaml

from tests.context_quality_module import MODULE, read_variables

REPO_ROOT = Path(__file__).resolve().parents[1]
FUNCTION_DIR = MODULE / "functions" / "fn_context_quality_metrics"
sys.path.insert(0, str(FUNCTION_DIR))

from cq.exclusion_rules import FieldType, parse_rules

EXAMPLES = MODULE / "examples"
DATAMODELS = REPO_ROOT / "modules" / "datamodels"
CDM = "cdf_cdm"
SYSTEM_SPACES = {CDM, "cdf_idm"}
SECTIONS = {"models", "exclusionRules"}

_BASE_FIELDS: dict[str, FieldType] = {
    "name": "text",
    "description": "text",
    "tags": "textList",
    "aliases": "textList",
    "sourceId": "text",
    "source": "relation",
}
# the direct relations (single or list) of the CogniteCore views that the examples use
CDM_RELATIONS: dict[str, set[str]] = {
    "CogniteAsset": {"parent", "root", "type", "assetClass", "object3D", "path"},
    "CogniteEquipment": {"asset", "equipmentType", "files"},
    "CogniteTimeSeries": {"unit", "assets", "equipment"},
    "CogniteFile": {"category", "assets"},
    "CogniteActivity": {"assets", "equipment", "timeSeries"},
}
# the fields a rule can use on those views, besides the base ones
CDM_FIELDS: dict[str, dict[str, FieldType]] = {
    "CogniteAsset": {"type": "relation", "assetClass": "relation", "parent": "relation", "root": "relation"},
    "CogniteEquipment": {"asset": "relation", "equipmentType": "relation", "manufacturer": "text"},
    "CogniteTimeSeries": {"unit": "relation", "isStep": "boolean", "sourceUnit": "text"},
    "CogniteFile": {"category": "relation", "mimeType": "text", "directory": "text", "isUploaded": "boolean"},
    "CogniteActivity": {},
}
# the types of the properties of the CogniteCore containers that a data model view maps (the module does not hold them)
CDM_CONTAINER_FIELDS: dict[str, dict[str, FieldType]] = {
    "CogniteSchedulable": {
        "startTime": "timestamp",
        "endTime": "timestamp",
        "scheduledStartTime": "timestamp",
        "scheduledEndTime": "timestamp",
    },
}
# a rule's kind is the Core view of the same nodes
KIND_OF_CORE_VIEW = {
    "CogniteAsset": "assets",
    "CogniteEquipment": "equipment",
    "CogniteTimeSeries": "timeSeries",
    "CogniteFile": "files",
}


class Model:
    """A data model of this repository: its views, their properties and their types, with the module's defaults."""

    def __init__(self, module: str):
        root = DATAMODELS / module
        self.variables = read_variables(root / "default.config.yaml")
        self.containers: dict[tuple[str, str], dict] = {}
        for path in (root / "data_modeling" / "containers").glob("*.yaml"):
            container = self._load(path)
            self.containers[(container["space"], container["externalId"])] = container["properties"]
        self.views = {
            view["externalId"]: view
            for view in (self._load(path) for path in (root / "data_modeling" / "views").glob("*.yaml"))
        }
        data_model = self._load(next((root / "data_modeling").glob("*.DataModel.yaml")))
        self.id = f"{data_model['space']}:{data_model['externalId']}:{data_model['version']}"
        self.listed = {item["externalId"] for item in data_model["views"] if item["space"] == data_model["space"]}

    def _load(self, path: Path) -> dict:
        text = re.sub(r"\{\{\s*(\w+)\s*\}\}", lambda m: self.variables[m.group(1)], path.read_text())
        return yaml.safe_load(text)

    def properties(self, view: str) -> dict[str, dict]:
        """Property name -> {"relation": bool, "type": FieldType | None}, with what the view inherits."""
        found: dict[str, dict] = {}
        for parent in self.views[view].get("implements", []):
            found.update(
                _cdm_properties(parent["externalId"])
                if parent["space"] in SYSTEM_SPACES
                else self.properties(parent["externalId"])
            )
        for name, prop in self.views[view].get("properties", {}).items():
            if "container" not in prop:  # an edge or reverse relation: no rule can use it, no link can name it
                found[name] = {"relation": False, "type": None}
                continue
            container = self.containers.get((prop["container"]["space"], prop["container"]["externalId"]))
            if container is None:  # a CogniteCore container: the property is a relation when it has a source
                core = CDM_CONTAINER_FIELDS.get(prop["container"]["externalId"], {})
                found[name] = {
                    "relation": "source" in prop,
                    "type": "relation" if "source" in prop else core.get(prop["containerPropertyIdentifier"]),
                }
                continue
            declared = container[prop["containerPropertyIdentifier"]]["type"]
            found[name] = {"relation": declared["type"] == "direct", "type": _field_type(declared)}
        return found


def _field_type(declared: dict) -> FieldType | None:
    kind, is_list = declared["type"], bool(declared.get("list"))
    if kind == "text":
        return "textList" if is_list else "text"
    if is_list:
        return None
    return {
        "int32": "number",
        "int64": "number",
        "float32": "number",
        "float64": "number",
        "boolean": "boolean",
        "timestamp": "timestamp",
        "date": "timestamp",
        "direct": "relation",
    }.get(kind)


def _cdm_properties(view: str) -> dict[str, dict]:
    fields = {**_BASE_FIELDS, **CDM_FIELDS.get(view, {})}
    found = {name: {"relation": name in CDM_RELATIONS.get(view, set()), "type": kind} for name, kind in fields.items()}
    for name in CDM_RELATIONS.get(view, set()):
        found.setdefault(name, {"relation": True, "type": None})
    return found


def _examples() -> list[Path]:
    return sorted(EXAMPLES.glob("run-config.*.yaml"))


def _load_example(path: Path) -> dict:
    loaded = yaml.safe_load(path.read_text())
    assert isinstance(loaded, dict), f"{path.name} must be a mapping with a models and an exclusionRules section"
    return loaded


def _views_of(model_id: str, models: dict[str, Model]) -> tuple[Model | None, str]:
    """The repository model that `model_id` names, or None for CogniteCore."""
    if model_id == f"{CDM}:CogniteCore:v1":
        return None, model_id
    for model in models.values():
        if model.id == model_id:
            return model, model_id
    raise AssertionError(
        f"{model_id} is neither CogniteCore nor a model of {sorted(models)} with its default variables"
    )


@pytest.fixture(scope="module")
def models() -> dict[str, Model]:
    return {
        "isa_manufacturing_extension": Model("isa_manufacturing_extension"),
        "cfihos_oil_and_gas_extension": Model("cfihos_oil_and_gas_extension"),
    }


def test_there_is_an_example_for_each_data_model_of_foundation():
    assert [path.name for path in _examples()] == [
        "run-config.cdm.yaml",
        "run-config.cfihos.yaml",
        "run-config.isa.yaml",
    ]


@pytest.mark.parametrize("path", _examples(), ids=lambda path: path.name)
def test_example_is_a_valid_run_config_file(path: Path, models: dict[str, Model]):
    config = _load_example(path)
    assert set(config) == SECTIONS, f"sections: {sorted(config)}"

    catalog: dict[str, dict[str, FieldType]] = {}
    same: dict[str, str] = {}
    for entry in config["models"]:
        model, model_id = _views_of(entry["model"], models)
        assert len(set(entry["links"])) == len(entry["links"]), "a link is listed twice"
        for link in entry["links"]:
            view, _, prop = link.partition(".")
            if model is None:
                assert prop in CDM_RELATIONS.get(view, set()), f"{link} is not a direct relation of {view}"
                properties = _cdm_properties(view)
                key = f"{model_id}/{view}"
                if view in KIND_OF_CORE_VIEW:
                    same[key] = KIND_OF_CORE_VIEW[view]
            else:
                assert view in model.listed, f"{view} is not a view of {model_id}"
                properties = model.properties(view)
                key = f"{model_id}/{view}"
                assert prop in properties, f"{view} has no property {prop}"
                assert properties[prop]["relation"], f"{link} is not a direct relation"
            catalog[key] = {name: p["type"] for name, p in properties.items() if p["type"] is not None}
    for view, kind in KIND_OF_CORE_VIEW.items():
        catalog[kind] = {name: p["type"] for name, p in _cdm_properties(view).items() if p["type"] is not None}

    parsed = parse_rules([config["exclusionRules"]], catalog, same)
    assert [(skip.label, skip.code.value, skip.reason) for skip in parsed.skipped] == []
    assert len(parsed.applied) == len(config["exclusionRules"])


README = MODULE / "README.md"
SKILL_REFERENCE = MODULE / "skills" / "context-quality-install" / "references" / "run-config-examples.md"


def test_readme_snippets_are_lines_of_the_example_files():
    section = README.read_text().split("### Step 6 (optional)")[1].split("## Module Structure")[0]
    snippets = re.findall(r"```yaml\n(.*?)```", section, flags=re.DOTALL)
    assert len(snippets) == len(_examples())
    for snippet in snippets:
        name, *body = snippet.splitlines()  # the first line is a comment that names the file
        path = EXAMPLES / name.lstrip("# ").strip()
        assert path.exists(), f"{name!r} does not name an example file"
        lines = {line.strip() for line in path.read_text().splitlines()}
        for line in body:
            assert line.strip() in lines, f"{line!r} is in the README but not in {path.name}"


@pytest.mark.parametrize("document", [README, SKILL_REFERENCE], ids=lambda path: path.name)
def test_documents_name_every_example_and_its_model(document: Path):
    text = document.read_text()
    for path in _examples():
        assert path.name in text, f"{document.name} does not mention {path.name}"
        for entry in _load_example(path)["models"]:
            assert entry["model"] in text, f"{document.name} does not name {entry['model']}"
