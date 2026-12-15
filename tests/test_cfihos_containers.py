"""CFIHOS enterprise containers: every property has a description (DM-03), every direct relation an index (DM-05)."""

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
