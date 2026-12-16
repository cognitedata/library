"""Tests for property naming in the CFIHOS model generator (cfihos_model_config) and in the generated YAML."""

import re
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
GENERATOR_SRC = REPO_ROOT / "modules" / "datamodels" / "cfihos_oil_and_gas_extension" / "cfihos_model_config" / "src"
SCHEMA_FILES = sorted(
    (REPO_ROOT / "modules" / "datamodels").glob("cfihos_oil_and_gas_extension*/data_modeling/*/*.yaml")
)
PROPERTY_DISPLAY_NAME = re.compile(r"^    name: (['\"]?)(.*?)\1\r?$", re.MULTILINE)

# Make the generator importable without installing it.
if str(GENERATOR_SRC) not in sys.path:
    sys.path.insert(0, str(GENERATOR_SRC))

from cfihos_utils.container import create_cfihos_container
from cfihos_utils.display_name import display_name
from classes.cfihos import CfihosClass, Property
from cognite.client.data_classes.data_modeling import Constraint, RequiresConstraint
from main import handle_config


def _property(name: str, uom_required: bool = False) -> Property:
    return Property(
        property_name=name,
        tag_property_CFIHOS_unique_id="CFIHOS-40000503",
        property_data_type="Number",
        property_definition="The lowest temperature at which an object is designed.",
        unit_of_measure_dimension_code=uom_required,
        unit_of_measure_dimension_name="temperature" if uom_required else None,
    )


def test_property_name_is_camel_case() -> None:
    prop = _property("lower limit design temperature")

    assert prop.clean_name == "lowerLimitDesignTemperature"
    assert prop.clean_id == "CFIHOS_40000503"


def test_property_named_like_uom_keeps_plain_cfihos_key() -> None:
    prop = _property("default uom")

    assert prop.clean_name == "defaultUom"
    assert prop.clean_id == "CFIHOS_40000503"


def test_uom_property_name_is_camel_case_and_keeps_cfihos_key() -> None:
    class_ = CfihosClass(
        tag_class_name="tool",
        CFIHOS_unique_id="CFIHOS-30000001",
        level=1,
        properties={"CFIHOS-40000503": _property("lower limit design temperature", uom_required=True)},
    )

    (uom,) = class_.uom_properties

    assert uom.clean_name == "lowerLimitDesignTemperatureUom"
    assert uom.clean_id == "CFIHOS_40000503_UOM"


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("lowerLimitDesignTemperature", "Lower limit design temperature"),
        ("Design Pressure Max UOM", "Design pressure max UOM"),
        ("piCompDev", "PI comp dev"),
        ("wctrID", "Wctr ID"),
        ("Aveva Tag Status", "AVEVA tag status"),
        ("Cfihos Tag Class Code", "CFIHOS tag class code"),
        ("I OType", "IO type"),
        ("Compressibility Factor Z", "Compressibility factor Z"),
        ("Compressibility Factor ZAt Inlet UOM", "Compressibility factor Z at inlet UOM"),
        ("compressibilityFactorZAtInletUom", "Compressibility factor Z at inlet UOM"),
        ("piExDesc", "PI ex desc"),
        ("Ex Certificate Number", "Ex certificate number"),
        ("ratedSpeedAt11Load", "Rated speed at 1/1 load"),
        ("Object3D", "Object 3D"),
        ("Last Changed (UTC)", "Last changed (UTC)"),
        ("Health, safety and environment equipment class", "Health, safety and environment equipment class"),
    ],
)
def test_display_name_is_sentence_case(name: str, expected: str) -> None:
    assert display_name(name) == expected


def test_generated_container_property_has_sentence_case_name() -> None:
    class_ = CfihosClass(
        tag_class_name="tool",
        CFIHOS_unique_id="CFIHOS-30000001",
        level=1,
        properties={"CFIHOS-40000503": _property("lower limit design temperature")},
    )

    container = create_cfihos_container(class_, "dm_dom_oil_and_gas", None)

    assert container.name == "Tool"
    assert container.properties["CFIHOS_40000503"].name == "Lower limit design temperature"
    assert container.properties["additionalProperties"].name == "Additional properties"


def test_generator_config_requires_tag_on_cfihos_containers() -> None:
    constraints = handle_config(GENERATOR_SRC / "config.yaml").cfihos.constraints or {}

    tag_present = Constraint.load(constraints["tagPresent"])

    assert isinstance(tag_present, RequiresConstraint)
    assert tag_present.require.external_id == "Tag"


@pytest.mark.parametrize("schema_file", SCHEMA_FILES, ids=lambda path: path.name)
def test_property_display_names_are_sentence_case(schema_file: Path) -> None:
    names = [match.group(2) for match in PROPERTY_DISPLAY_NAME.finditer(schema_file.read_text(encoding="utf-8"))]

    assert [name for name in names if display_name(name) != name] == []
