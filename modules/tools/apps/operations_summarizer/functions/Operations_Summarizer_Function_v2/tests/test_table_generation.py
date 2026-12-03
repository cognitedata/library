"""Characterize table output before changing function parameters."""

from types import SimpleNamespace

import data_retrieval
import pytest
import table_generation


def test_create_markdown_table_empty_and_multiple_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    columns = [
        {"header": "ID", "property": "externalId"},
        {"header": "Name", "property": "name", "default": "missing"},
    ]
    nodes = [
        SimpleNamespace(external_id="a", properties={"view": {"name": "one|two\nthree"}}),
        SimpleNamespace(external_id="b", properties={"view": {"name": ""}}),
    ]
    monkeypatch.setitem(data_retrieval.VIEW_ID_MAPPING, "assets", "view")
    # Act
    empty = table_generation.create_markdown_table(columns, [], "assets")
    table = table_generation.create_markdown_table(columns, nodes, "assets")

    # Assert
    assert empty == ""
    assert table == "| ID | Name |\n|---|---|\n| a | one|two\nthree |\n| b | missing |\n"


def test_generate_table_respects_limit_and_unknown_type(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    columns = [SimpleNamespace(header="ID", property="externalId", formatter=None, default="N/A")]
    monkeypatch.setitem(table_generation.DATA_TYPE_CONFIGS, "example", SimpleNamespace(table_columns=columns))
    nodes = [SimpleNamespace(external_id="a"), SimpleNamespace(external_id="b")]
    # Act
    table = table_generation.generate_table_for_instances("example", nodes, limit=1)

    # Assert
    assert table == "| ID |\n|---|\n| a |\n"
    assert table_generation.generate_table_for_instances("unknown", nodes) == ""
