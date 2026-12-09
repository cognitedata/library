"""Handler contract: any per-type failure fails the whole run and saves nothing."""

import json
from dataclasses import dataclass
from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, call

import handler
import pdf_generation
import pytest
import summary_generation
from config import runtime
from data_retrieval import FetchRequest

_TYPES = ["assets", "files"]
_ROW = object()


@dataclass
class HandlerMocks:
    agent: MagicMock
    helper: MagicMock
    fetch: MagicMock
    process: MagicMock


@pytest.fixture
def handler_mocks() -> HandlerMocks:
    return HandlerMocks(
        agent=MagicMock(return_value="agent"),
        helper=MagicMock(),
        fetch=MagicMock(return_value=([_ROW], False, False)),
        process=MagicMock(return_value=("", "### Section\ntext")),
    )


@pytest.fixture
def saved(monkeypatch: pytest.MonkeyPatch, handler_mocks: HandlerMocks) -> MagicMock:
    """Patch every collaborator of ``_handle_summary``; returns the ``save_summary_to_cdf`` mock."""
    save = MagicMock(return_value={"external_id": "ops_summary_x", "space": "sp"})
    monkeypatch.setattr(handler, "save_summary_to_cdf", save)
    monkeypatch.setattr(handler, "get_config", lambda data, client: _config())
    monkeypatch.setattr(handler, "ensure_agent_exists", handler_mocks.agent)
    monkeypatch.setattr(handler, "CDFHelper", MagicMock(return_value=handler_mocks.helper))
    monkeypatch.setattr(runtime, "timezone_offset_hours", 0)
    monkeypatch.setattr(runtime, "data_instances_space", "")
    monkeypatch.setattr(handler, "DATA_TYPE_ORDER", list(_TYPES))
    monkeypatch.setattr(
        handler,
        "DATA_TYPE_CONFIGS",
        {name: SimpleNamespace(display_name=name.title(), is_special_case=False) for name in _TYPES},
    )
    monkeypatch.setattr(handler, "fetch_instances_for_data_type", handler_mocks.fetch)
    monkeypatch.setattr(handler, "process_dataset", handler_mocks.process)
    monkeypatch.setattr(summary_generation.time_module, "sleep", lambda _seconds: None)
    return save


def _config() -> dict[str, Any]:
    return {
        "summary_contents": dict.fromkeys(_TYPES, True),
        "prompt_templates": {},
        "agent_instructions": "",
        "chunk_size": 50,
        "save_to_cdf": True,
        "generate_pdf": False,
    }


def _use_real_process_dataset(monkeypatch: pytest.MonkeyPatch, helper: MagicMock) -> MagicMock:
    """Run only the ``assets`` type through the real ``process_dataset`` with the given agent helper."""
    cfg = _config()
    cfg["summary_contents"] = {"assets": True}
    monkeypatch.setattr(handler, "get_config", lambda data, client: cfg)
    monkeypatch.setattr(handler, "CDFHelper", lambda _client: helper)
    monkeypatch.setattr(handler, "process_dataset", summary_generation.process_dataset)
    monkeypatch.setattr(handler, "DATA_TYPE_ORDER", ["assets"])
    table = MagicMock(return_value="TABLE")
    monkeypatch.setattr(summary_generation, "generate_table_for_instances", table)
    monkeypatch.setattr(runtime, "prompt_header", "{num_instances} {data_type} {start_time} {end_time} {table_text}")
    return table


def _run(**data: Any) -> dict[str, Any]:
    return handler.handle({"summary_period_start": "2026-11-01", "summary_period_end": "2026-11-24", **data})


@pytest.mark.parametrize(("task", "target"), [("summary", "_handle_summary"), ("podcast", "handle_podcast")])
def test_handle_forwards_cdf_runtime_arguments(task: str, target: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    data = {"task": task}
    client = MagicMock()
    secrets = {"secret": "not-logged"}
    call_info = {"call_id": "call"}
    delegate = MagicMock(return_value={"success": True})
    monkeypatch.setattr(handler, target, delegate)

    # Act
    result = handler.handle(data, client, secrets, call_info)

    # Assert
    assert result == {"success": True}
    if task == "podcast":
        delegate.assert_called_once_with(data, client, secrets, call_info)
    else:
        delegate.assert_called_once_with(data, client)


def test_success_saves_once(saved: MagicMock, handler_mocks: HandlerMocks) -> None:
    # Arrange
    # Act
    result = _run()
    # Assert
    assert result["success"] is True
    saved.assert_called_once_with(
        None,
        pdf_generation.SummaryDocument(
            result["markdown"],
            "2026-11-01",
            "2026-11-24",
            generate_pdf=False,
            content_types=["assets", "files"],
        ),
    )
    start = datetime(2026, 11, 1, tzinfo=UTC)
    end = datetime(2026, 11, 25, tzinfo=UTC)
    assert handler_mocks.fetch.call_args_list == [
        call(None, FetchRequest("assets", handler.DATA_TYPE_CONFIGS["assets"], start, end)),
        call(None, FetchRequest("files", handler.DATA_TYPE_CONFIGS["files"], start, end)),
    ]
    assert handler_mocks.process.call_args_list == [
        call(
            [_ROW],
            "assets",
            summary_generation.SummaryContext(handler_mocks.helper, "agent", start, end, {}, _config()),
        ),
        call(
            [_ROW], "files", summary_generation.SummaryContext(handler_mocks.helper, "agent", start, end, {}, _config())
        ),
    ]
    handler_mocks.agent.assert_called_once_with(None, agent_id=None, instructions="")


def test_success_emits_structured_start_log(saved: MagicMock, capsys: pytest.CaptureFixture[str]) -> None:
    # Arrange
    # Act
    result = _run()

    # Assert
    assert result["success"] is True
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(record["level"] == "INFO" and "STARTED" in record["message"] for record in records)


def test_failure_emits_structured_error_log(
    saved: MagicMock, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Arrange
    monkeypatch.setattr(handler, "get_config", MagicMock(side_effect=RuntimeError("private-value")))

    # Act
    result = _run()

    # Assert
    assert result["success"] is False
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(record["level"] == "ERROR" and record["exception_type"] == "RuntimeError" for record in records)
    assert "private-value" not in str(records)


def test_type_failure_fails_run_and_saves_nothing(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    def fetch(_client: Any, request: FetchRequest) -> tuple[list[object], bool, bool]:
        if request.data_type == "files":
            raise RuntimeError("boom")
        return [object()], False, False

    monkeypatch.setattr(handler, "fetch_instances_for_data_type", fetch)

    # Act
    result = _run()

    # Assert
    assert result["success"] is False
    assert result["failed_types"] == ["files"]
    assert result["markdown"] == ""
    saved.assert_not_called()


def test_agent_failure_in_chunk_fails_run(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    helper = MagicMock()
    helper.agent_chat.side_effect = RuntimeError("agent down")
    _use_real_process_dataset(monkeypatch, helper)

    # Act
    result = _run()

    # Assert
    assert result["success"] is False
    assert result["failed_types"] == ["assets"]
    saved.assert_not_called()


def test_transient_agent_error_is_retried(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    helper = MagicMock()
    helper.agent_chat.side_effect = [TimeoutError("slow"), SimpleNamespace(text="summary")]
    table = _use_real_process_dataset(monkeypatch, helper)

    # Act
    result = _run()

    # Assert
    assert result["success"] is True
    saved.assert_called_once()
    table.assert_called_once_with("assets", [_ROW])


def test_start_after_end_is_error(saved: MagicMock) -> None:
    # Arrange
    # Act
    result = _run(summary_period_start="2026-02-10", summary_period_end="2026-02-01")
    # Assert
    assert result["success"] is False
    assert "on or before" in result["error"]
    saved.assert_not_called()


def test_partial_summary_contents_disables_missing_types(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    fetched: list[str] = []

    def fetch(_client: Any, request: FetchRequest) -> tuple[list[object], bool, bool]:
        fetched.append(request.data_type)
        return [object()], False, False

    monkeypatch.setattr(handler, "fetch_instances_for_data_type", fetch)

    # Act
    result = _run(summary_contents={"assets": True})

    # Assert
    assert result["success"] is True
    assert fetched == ["assets"]


def test_empty_summary_contents_is_error(saved: MagicMock) -> None:
    # Arrange
    # Act
    result = _run(summary_contents={"assets": False})
    # Assert
    assert result["success"] is False
    assert "at least one data type" in result["error"]
    saved.assert_not_called()


def test_cdf_result_includes_space(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(pdf_generation, "ensure_space_exists", MagicMock(return_value=None))
    client = MagicMock()
    client.config.project = "p"
    client.config.base_url = "https://example.cognitedata.com"

    # Act
    result = pdf_generation.save_summary_to_cdf(
        client,
        pdf_generation.SummaryDocument(
            "# text",
            "2026-11-01",
            "2026-11-24",
            generate_pdf=False,
            fusion_domain="example.fusion.cognite.com",
            summary_space="my_space",
        ),
    )

    # Assert
    assert result["space"] == "my_space"


def test_handler_passes_configured_data_instances_space_to_fetch(
    saved: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    captured_spaces: list[str | None] = []

    def fake_fetch(_client: Any, request: FetchRequest) -> tuple[list[object], bool, bool]:
        captured_spaces.append(request.space)
        return [], False, False

    cfg = _config()
    cfg["summary_contents"] = {"assets": True}
    cfg["data_instances_space"] = "inst_source_only"
    cfg["save_to_cdf"] = False
    monkeypatch.setattr(handler, "get_config", lambda _data, _client: cfg)
    monkeypatch.setattr(handler, "fetch_instances_for_data_type", fake_fetch)
    monkeypatch.setattr(handler, "DATA_TYPE_ORDER", ["assets"])

    # Act
    result = _run(save_to_cdf=False)

    # Assert
    assert result["success"] is True
    assert captured_spaces == ["inst_source_only"]


def test_save_failure_keeps_markdown_and_reports_counts(saved: MagicMock) -> None:
    # Arrange
    saved.side_effect = RuntimeError("disk full")

    # Act
    result = _run()

    # Assert
    assert result["success"] is False
    assert result["error"] == "Failed to save summary: disk full"
    assert "### Section" in result["markdown"]
    assert result["instance_counts"] == {"assets": 1, "files": 1}
    assert result["truncation_warnings"] == []
    assert result["data_type_truncation"]["assets"]["had_more_in_cdf"] is False


def test_truncation_is_reported_per_type_and_as_warning(saved: MagicMock, handler_mocks: HandlerMocks) -> None:
    # Arrange
    handler_mocks.fetch.return_value = ([_ROW], True, True)

    # Act
    result = _run()

    # Assert
    assert result["success"] is True
    assert len(result["truncation_warnings"]) == 2
    assert result["truncation_warnings"][0].startswith("assets: included up to")
    assert result["data_type_truncation"]["files"] == {
        "limit": runtime.max_instances_per_datatype,
        "had_more_in_cdf": True,
    }


def test_persona_key_ignores_explicit_summary_contents(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    fetched: list[str] = []

    def fetch(_client: Any, request: FetchRequest) -> tuple[list[object], bool, bool]:
        fetched.append(request.data_type)
        return [object()], False, False

    monkeypatch.setattr(handler, "fetch_instances_for_data_type", fetch)

    # Act
    result = _run(summary_contents={"assets": True}, persona_key="engineer")

    # Assert
    assert result["success"] is True
    assert fetched == ["assets", "files"]


def test_empty_type_yields_placeholder_section(saved: MagicMock, handler_mocks: HandlerMocks) -> None:
    # Arrange
    handler_mocks.fetch.return_value = ([], False, False)

    # Act
    result = _run()

    # Assert
    assert result["success"] is True
    handler_mocks.process.assert_not_called()
    assert "No new files added during this period." in result["markdown"]
    assert result["instance_counts"] == {"assets": 0, "files": 0}


def test_empty_work_orders_yield_special_placeholder(saved: MagicMock, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    cfg = _config()
    cfg["summary_contents"] = {"work_orders": True}
    monkeypatch.setattr(handler, "get_config", lambda _data, _client: cfg)
    monkeypatch.setattr(handler, "DATA_TYPE_ORDER", ["work_orders"])
    monkeypatch.setattr(
        handler,
        "DATA_TYPE_CONFIGS",
        {"work_orders": SimpleNamespace(display_name="Work orders", is_special_case=True)},
    )
    monkeypatch.setattr(handler, "fetch_instances_for_data_type", MagicMock(return_value=([], False, False)))

    # Act
    result = _run()

    # Assert
    assert result["success"] is True
    assert "No work orders were completed, ongoing, or scheduled during the summary period." in result["markdown"]


def test_period_bounds_end_is_exclusive_next_midnight(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(runtime, "timezone_offset_hours", 2)

    # Act
    start, end = handler._period_bounds(date(2026, 11, 1), date(2026, 11, 24))

    # Assert
    assert start.isoformat() == "2026-11-01T00:00:00+02:00"
    assert end.isoformat() == "2026-11-25T00:00:00+02:00"


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        ({}, {"assets": True, "files": True}),
        ({"summary_contents": {"assets": True}}, {"assets": True, "files": False}),
        ({"summary_contents": {"assets": True}, "persona_key": "engineer"}, {"assets": True, "files": True}),
    ],
)
def test_resolve_summary_contents(
    data: dict[str, Any], expected: dict[str, bool], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    monkeypatch.setattr(handler, "DATA_TYPE_ORDER", list(_TYPES))

    # Act
    result = handler._resolve_summary_contents(_config(), data)

    # Assert
    assert result == expected
