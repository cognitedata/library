"""Every property in the CFIHOS enterprise containers has a description (data modeling check DM-03)."""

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
