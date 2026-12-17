"""CFIHOS enterprise containers: every property has a description (DM-03), every direct relation an index (DM-05),
every requires constraint is named after its target: externalId without "Cognite", first letter lowercase, + "Present",
display names are sentence case (NC-09), and container and view externalIds are singular."""

import re
from pathlib import Path

import pytest
import yaml

CONTAINERS_DIR = (
    Path(__file__).resolve().parents[1]
    / "modules"
    / "datamodels"
    / "cfihos_oil_and_gas_extension"
    / "data_modeling"
    / "containers"
)
CONTAINER_FILES = sorted(CONTAINERS_DIR.glob("*.Container.yaml"))
VIEW_FILES = sorted(CONTAINERS_DIR.parents[2].glob("cfihos_oil_and_gas_extension*/data_modeling/views/*.View.yaml"))
SPACE_FILES = sorted(CONTAINERS_DIR.parents[2].glob("cfihos_oil_and_gas_extension*/data_modeling/*.Space.yaml"))
# Property sets (CommonLCIProperties) and mass nouns (TimeSeries) end in "s" without being plural.
SINGULAR_ENDINGS = ("Properties", "Series", "ss")
# File is a reserved DMS view and container externalId; SearchFiles mirrors the enterprise Files view.
PLURAL_EXTERNAL_IDS = {"Files", "SearchFiles"}


def test_container_files_are_found() -> None:
    assert CONTAINER_FILES


@pytest.mark.parametrize("container_file", CONTAINER_FILES, ids=lambda path: path.name)
def test_container_properties_have_descriptions(container_file: Path) -> None:
    container = yaml.safe_load(container_file.read_text(encoding="utf-8"))

    missing = [
        identifier
        for identifier, prop in container["properties"].items()
        if not str(prop.get("description") or "").strip()
    ]

    assert missing == []


@pytest.mark.parametrize("container_file", CONTAINER_FILES, ids=lambda path: path.name)
def test_direct_relations_are_indexed(container_file: Path) -> None:
    container = yaml.safe_load(container_file.read_text(encoding="utf-8"))
    if container["usedFor"] != "node":
        pytest.skip("record containers have no indexes")
    indexed = {identifier for index in (container.get("indexes") or {}).values() for identifier in index["properties"]}

    # btree indexes are not supported on direct relation lists with maxListSize above 300.
    unindexed = [
        identifier
        for identifier, prop in container["properties"].items()
        if prop["type"]["type"] == "direct" and prop["type"].get("maxListSize", 0) <= 300 and identifier not in indexed
    ]

    assert unindexed == []


@pytest.mark.parametrize("container_file", CONTAINER_FILES, ids=lambda path: path.name)
def test_requires_constraints_are_named_after_their_target(container_file: Path) -> None:
    container = yaml.safe_load(container_file.read_text(encoding="utf-8"))

    misnamed: list[str] = []
    for identifier, constraint in (container.get("constraints") or {}).items():
        if constraint.get("constraintType") != "requires":
            continue
        target = constraint["require"]["externalId"].removeprefix("Cognite")
        expected = f"{target[0].lower()}{target[1:]}Present"
        if identifier != expected:
            misnamed.append(f"{identifier} -> {expected}")

    assert misnamed == []


@pytest.mark.parametrize("container_file", CONTAINER_FILES, ids=lambda path: path.name)
def test_indexes_are_named_after_their_property(container_file: Path) -> None:
    container = yaml.safe_load(container_file.read_text(encoding="utf-8"))

    # Indexes on CFIHOS-code properties are named after what the code means (facility for CFIHOS_10000005).
    misnamed = [
        identifier
        for identifier, index in (container.get("indexes") or {}).items()
        if identifier.endswith("Index")
        or (identifier != index["properties"][0] and not index["properties"][0].startswith("CFIHOS_"))
    ]

    assert misnamed == []


@pytest.mark.parametrize("container_file", CONTAINER_FILES, ids=lambda path: path.name)
def test_container_has_sentence_case_display_name(container_file: Path) -> None:
    name = yaml.safe_load(container_file.read_text(encoding="utf-8")).get("name") or ""

    assert name[:1].isupper()
    assert not re.fullmatch(r"[A-Z][a-z0-9]+([A-Z][a-z0-9]*)+", name)


@pytest.mark.parametrize("space_file", SPACE_FILES, ids=lambda path: path.name)
def test_space_has_display_name(space_file: Path) -> None:
    name = yaml.safe_load(space_file.read_text(encoding="utf-8")).get("name") or ""

    assert name[:1].isupper()
    assert name.endswith((" DM DOM", " DM SOL", " instance space"))


@pytest.mark.parametrize("schema_file", CONTAINER_FILES + VIEW_FILES, ids=lambda path: path.name)
def test_external_id_is_singular(schema_file: Path) -> None:
    external_id = yaml.safe_load(schema_file.read_text(encoding="utf-8"))["externalId"]

    assert not external_id.endswith("s") or external_id.endswith(SINGULAR_ENDINGS) or external_id in PLURAL_EXTERNAL_IDS
