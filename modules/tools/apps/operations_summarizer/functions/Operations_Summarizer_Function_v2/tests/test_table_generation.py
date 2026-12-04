"""Characterize table output before changing function parameters."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import config
import data_retrieval
import pytest
import table_generation
import yaml


def _load_real_config_node() -> dict[str, Any]:
    node_path = Path(__file__).resolve().parents[3] / "data_modeling" / "ops_summarizer_config.Node.yaml"
    raw = node_path.read_text(encoding="utf-8")
    for var, val in [
        ("{{ ops_config_version }}", "v2"),
        ("{{ ops_cdm_view_version }}", "v1"),
        ("{{ ops_summaries_space }}", "ops_summaries"),
        ("{{ ops_data_instances_space }}", "inst_data"),
        ("{{ ops_agent_external_id }}", "operation_summarizer_helper_agent"),
        ("{{ ops_agent_model }}", "cognite/balanced"),
        ("{{ ops_agent_name }}", "Operation Summarizer Agent"),
        ("{{ ops_limits_chunk_size }}", "50"),
        ("{{ ops_limits_instance_query_limit }}", "1000"),
        ("{{ ops_limits_max_instances_per_datatype }}", "15000"),
        ("{{ ops_limits_summary_list_page_size }}", "15"),
        ("{{ ops_limits_operation_summary_picker_max }}", "500"),
        ("{{ ops_limits_default_page_size }}", "5"),
        ("{{ ops_limits_retry_base_ms }}", "1000"),
        ("{{ ops_limits_retry_max_delay_ms }}", "30000"),
        ("{{ ops_limits_concurrency_default }}", "8"),
        ("{{ ops_limits_concurrency_delete }}", "2"),
        ("{{ ops_limits_concurrency_agent }}", "3"),
    ]:
        raw = raw.replace(var, val)
    doc = yaml.safe_load(raw)
    node = doc[0] if isinstance(doc, list) else doc
    return node["sources"][0]["properties"]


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


@pytest.mark.parametrize(
    ("data_type", "external_id", "props", "expected_values"),
    [
        (
            "assets",
            "pump-101",
            {
                "name": "Main Feed Pump 101",
                "description": "High-pressure centrifugal feed pump",
                "parent": {"externalId": "unit-1"},
            },
            ["Main Feed Pump 101", "High-pressure centrifugal feed pump"],
        ),
        (
            "files",
            "doc-1",
            {
                "name": "Pump Manual.pdf",
                "description": "Operating procedure",
                "assets": [{"externalId": "pump-101"}],
            },
            ["Pump Manual.pdf", "Operating procedure", "pump-101"],
        ),
        (
            "work_orders",
            "wo-42",
            {
                "name": "Replace seal",
                "description": "Mechanical seal leak on pump",
                "startTime": "2026-01-01T08:00:00Z",
                "endTime": "2026-01-02T16:00:00Z",
                "assets": [{"externalId": "pump-101"}],
            },
            ["Replace seal", "Mechanical seal leak on pump", "2026-01-01", "2026-01-02", "pump-101"],
        ),
        (
            "time_series",
            "ts-pressure-1",
            {
                "name": "Discharge Pressure",
                "description": "Pump 101 outlet pressure in bar",
            },
            ["Discharge Pressure", "Pump 101 outlet pressure in bar"],
        ),
        (
            "equipment",
            "eq-motor-1",
            {
                "name": "Drive Motor 1",
                "description": "Electric induction motor",
                "equipmentType": "Motor",
            },
            ["Drive Motor 1", "Electric induction motor", "Motor"],
        ),
    ],
)
def test_generate_table_populates_metadata_for_all_five_data_types(
    data_type: str,
    external_id: str,
    props: dict[str, Any],
    expected_values: list[str],
) -> None:
    # Arrange
    config.bind_from_node(_load_real_config_node())
    view_id = config.DATA_TYPE_CONFIGS[data_type].view_id
    fake_instance = SimpleNamespace(external_id=external_id, properties={view_id: props})

    # Act
    table = table_generation.generate_table_for_instances(data_type, [fake_instance])

    # Assert
    for expected in expected_values:
        assert expected in table, f"Expected {expected!r} in {data_type} table, got:\n{table}"
