"""Podcast handler logging behavior."""

import json
from unittest.mock import MagicMock

import podcast_handler
import pytest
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
