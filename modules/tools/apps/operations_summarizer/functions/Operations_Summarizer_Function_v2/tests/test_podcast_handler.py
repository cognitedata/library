"""Podcast handler logging behavior."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import config
import podcast_config
import podcast_handler
import pytest
from cognite.client.data_classes.data_modeling import ViewId
from save_results import PodcastSaveRequest


def test_podcast_does_not_log_input_keys_or_values(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Arrange
    config = {
        "summary_space": "space",
        "podcast_agent_id": None,
        "podcast_instructions": "",
        "voice": "voice",
        "speed": 1.0,
        "generate_audio": False,
        "save_to_cdf": False,
        "fusion_domain": None,
    }
    monkeypatch.setattr(podcast_handler, "get_podcast_config", MagicMock(return_value=config))

    # Act
    result = podcast_handler.handle_podcast({"summary_markdown": " ", "sensitive_key": "sensitive_value"})

    # Assert
    assert result["success"] is False
    output = capsys.readouterr().out
    assert "sensitive_key" not in output
    assert "sensitive_value" not in output


def test_podcast_failure_emits_traceback_on_each_invocation(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Arrange
    monkeypatch.setattr(podcast_handler, "get_podcast_config", MagicMock(side_effect=RuntimeError("private-value")))

    # Act & Assert
    for _ in range(2):
        assert podcast_handler.handle_podcast({})["success"] is False

    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    errors = [record for record in records if record["level"] == "ERROR"]
    assert len(errors) == 2
    assert all(record["exception_type"] == "RuntimeError" for record in errors)
    assert all("get_podcast_config" in record["traceback"] for record in errors)
    assert "private-value" not in str(records)


def test_podcast_generates_audio_and_saves_results(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    config = {
        "summary_space": "space",
        "podcast_agent_id": "agent",
        "podcast_instructions": "instructions",
        "voice": "voice",
        "speed": 1.2,
        "generate_audio": True,
        "save_to_cdf": True,
        "fusion_domain": "fusion.example.test",
    }
    client = MagicMock()
    helper = MagicMock()
    select_agent = MagicMock(return_value="agent")
    generate_script = MagicMock(return_value="spoken script")
    generate_audio = MagicMock(return_value=b"audio")
    save = MagicMock(return_value={"audio_external_id": "audio-id"})
    monkeypatch.setattr(podcast_handler, "get_podcast_config", MagicMock(return_value=config))
    monkeypatch.setattr(podcast_handler, "load_app_config", MagicMock(return_value={}))
    monkeypatch.setattr(podcast_handler, "bind_from_node", MagicMock())
    monkeypatch.setattr(podcast_handler, "CDFHelper", MagicMock(return_value=helper))
    monkeypatch.setattr(podcast_handler, "ensure_podcast_agent", select_agent)
    monkeypatch.setattr(podcast_handler, "generate_podcast_script", generate_script)
    monkeypatch.setattr(podcast_handler, "generate_audio", generate_audio)
    monkeypatch.setattr(podcast_handler, "save_podcast_to_cdf", save)

    # Act
    result = podcast_handler.handle_podcast(
        {
            "summary_markdown": "summary",
            "source_summary_id": "summary-id",
            "start_date": "2026-01-01",
            "end_date": "2026-01-02",
        },
        client,
    )

    # Assert
    assert result == {
        "success": True,
        "script": "spoken script",
        "source_summary_id": "summary-id",
        "audio_generated": True,
        "audio_size_bytes": 5,
        "cdf_result": {"audio_external_id": "audio-id"},
    }
    select_agent.assert_called_once_with(helper, "agent", "instructions")
    generate_script.assert_called_once_with(helper, "agent", "summary")
    generate_audio.assert_called_once_with("spoken script", voice="voice", speed=1.2)
    save.assert_called_once_with(
        client,
        PodcastSaveRequest(
            script="spoken script",
            audio_bytes=b"audio",
            start_date="2026-01-01",
            end_date="2026-01-02",
            fusion_domain="fusion.example.test",
            source_summary_id="summary-id",
        ),
    )


def _sample_config_node() -> dict:
    return {
        "schemaVersion": 1,
        "spaces": {"summaries": "ops_summaries", "dataInstances": "ops_data"},
        "externalIdPrefixes": {"operationSummary": "ops_summary_", "podcast": "ops_podcast_"},
        "limits": {"chunkSize": 50, "maxInstancesPerDatatype": 1000, "instanceQueryLimit": 500},
        "agent": {
            "name": "Operation Summarizer Agent",
            "externalId": "operation_summarizer_helper_agent",
            "defaultLanguageModel": "cognite/balanced",
        },
        "dataModel": {
            "views": {
                "summaryOutputFile": {"space": "cdf_cdm", "externalId": "CogniteFile", "version": "v1"},
                "asset": {"space": "cdf_cdm", "externalId": "CogniteAsset", "version": "v1"},
            }
        },
        "dataTypes": {
            "assets": {
                "displayName": "Assets",
                "view": "asset",
                "enabledByDefault": True,
                "tableColumns": [{"header": "Name", "property": "name"}],
            }
        },
        "prompts": {
            "header": "Header",
            "holistic": "Holistic",
            "agentInstructions": "Instructions",
            "dataTypes": {
                "assets": "Assets prompt",
                "files": "Files prompt",
                "work_orders": "Work orders prompt",
                "time_series": "Time series prompt",
                "equipment": "Equipment prompt",
            },
        },
        "defaults": {
            "timezoneOffsetHours": 0,
            "summaryPeriodDays": 7,
            "personaPresets": {"engineer": ["assets"]},
        },
    }


def test_cold_start_podcast_binds_summary_prefix_before_finding_latest_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    monkeypatch.setattr(config.runtime, "operation_summary_prefix", "")
    file_view = ViewId(space="cdf_cdm", external_id="CogniteFile", version="v1")
    monkeypatch.setattr(podcast_config.runtime, "file_view", file_view)
    node_data = _sample_config_node()
    monkeypatch.setattr(
        podcast_handler,
        "get_podcast_config",
        MagicMock(
            return_value={
                "summary_space": "ops_summaries",
                "podcast_agent_id": "operation_summarizer_helper_agent",
                "podcast_instructions": "Be brief.",
                "voice": "en-US-AndrewNeural",
                "speed": 1.0,
                "generate_audio": False,
                "save_to_cdf": False,
                "fusion_domain": None,
            }
        ),
    )
    monkeypatch.setattr(podcast_handler, "load_app_config", MagicMock(return_value=node_data))
    monkeypatch.setattr(podcast_handler, "ensure_podcast_agent", MagicMock(return_value="agent-1"))
    monkeypatch.setattr(podcast_handler, "generate_podcast_script", MagicMock(return_value="Spoken script."))

    latest_node = SimpleNamespace(external_id="ops_summary_2026-11-01_2026-11-24_1", created_time=1732400000000)
    retrieved_node = SimpleNamespace(
        properties={file_view: {"sourceContext": "# Operations Summary\n- Pump 101 inspected."}}
    )
    client = MagicMock()
    client.config.project = "demo-proj"
    client.data_modeling.instances.list.return_value = [latest_node]
    client.data_modeling.instances.retrieve.return_value = SimpleNamespace(nodes=[retrieved_node])

    # Act
    res = podcast_handler.handle_podcast(
        {"task": "podcast", "generate_audio": False, "save_to_cdf": False},
        client=client,
    )

    # Assert
    assert res["success"] is True, f"Expected cold-start podcast to find latest summary, got: {res}"
    assert res["source_summary_id"] == "ops_summary_2026-11-01_2026-11-24_1"
    assert config.runtime.operation_summary_prefix == "ops_summary_"


def test_podcast_handler_reports_failure_when_cdf_save_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(
        podcast_handler,
        "get_podcast_config",
        MagicMock(
            return_value={
                "summary_space": "ops_summaries",
                "generate_audio": False,
                "save_to_cdf": True,
                "podcast_agent_id": "agent-1",
                "podcast_instructions": "Be brief.",
                "fusion_domain": "example.fusion.cognite.com",
                "voice": "en-US-AndrewNeural",
                "speed": 1.0,
            }
        ),
    )
    monkeypatch.setattr(podcast_handler, "ensure_podcast_agent", MagicMock(return_value="agent-1"))
    monkeypatch.setattr(
        podcast_handler,
        "generate_podcast_script",
        MagicMock(return_value="Welcome to the operations briefing."),
    )
    monkeypatch.setattr(
        podcast_handler,
        "save_podcast_to_cdf",
        MagicMock(side_effect=RuntimeError("403 Forbidden")),
    )

    # Act
    res = podcast_handler.handle_podcast(
        {
            "task": "podcast",
            "summary_markdown": "Long operational summary " * 20,
            "save_to_cdf": True,
        },
        client=None,
    )

    # Assert
    assert res["success"] is False, f"Expected success=False when CDF save fails, got: {res}"
    assert "403 Forbidden" in res["cdf_save_error"]
    assert "403 Forbidden" in res["error"]


def test_podcast_handler_reports_failure_when_audio_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(
        podcast_handler,
        "get_podcast_config",
        MagicMock(
            return_value={
                "summary_space": "ops_summaries",
                "generate_audio": True,
                "save_to_cdf": False,
                "podcast_agent_id": "agent-1",
                "podcast_instructions": "Be brief.",
                "fusion_domain": "example.fusion.cognite.com",
                "voice": "en-US-AndrewNeural",
                "speed": 1.0,
            }
        ),
    )
    monkeypatch.setattr(podcast_handler, "ensure_podcast_agent", MagicMock(return_value="agent-1"))
    monkeypatch.setattr(
        podcast_handler,
        "generate_podcast_script",
        MagicMock(return_value="Welcome to the operations briefing."),
    )
    monkeypatch.setattr(
        podcast_handler,
        "generate_audio",
        MagicMock(side_effect=RuntimeError("TTS unavailable")),
    )

    # Act
    res = podcast_handler.handle_podcast(
        {
            "task": "podcast",
            "summary_markdown": "Long operational summary " * 20,
            "generate_audio": True,
            "save_to_cdf": False,
        },
        client=None,
    )

    # Assert
    assert res["success"] is False, f"Expected success=False when audio fails, got: {res}"
    assert res["audio_generated"] is False
    assert "TTS unavailable" in res["audio_error"]
    assert "TTS unavailable" in res["error"]
