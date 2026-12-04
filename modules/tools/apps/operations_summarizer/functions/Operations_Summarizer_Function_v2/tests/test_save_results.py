"""Podcast IDs and latest-summary lookup after the data space merge."""

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest
import requests
from cognite.client.data_classes.data_modeling import ViewId
from config import runtime as summary_runtime
from podcast_config import runtime
from save_results import (
    PodcastIdentity,
    PodcastSaveRequest,
    UploadSpec,
    _find_latest_summary,
    _upload_with_retry,
    fetch_summary_text,
    podcast_external_ids,
    save_podcast_to_cdf,
)


def test_upload_succeeds_without_retry() -> None:
    # Arrange
    client = MagicMock()
    client.files.upload_content_bytes.return_value = "uploaded"

    # Act
    result = _upload_with_retry(client, UploadSpec(b"content", "space", "file"))

    # Assert
    assert result == "uploaded"
    client.files.upload_content_bytes.assert_called_once_with(content=b"content", instance_id=("space", "file"))


def test_upload_retries_and_emits_warning(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    # Arrange
    client = MagicMock()
    client.files.upload_content_bytes.side_effect = [RuntimeError("not found"), "uploaded"]
    sleep = MagicMock()
    monkeypatch.setattr("save_results.time.sleep", sleep)

    # Act
    result = _upload_with_retry(client, UploadSpec(b"content", "space", "file", max_retries=2, initial_delay=0.1))

    # Assert
    assert result == "uploaded"
    assert client.files.upload_content_bytes.call_count == 2
    sleep.assert_called_once_with(0.1)
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(record["level"] == "WARNING" and "retrying" in record["message"] for record in records)


def test_upload_exhaustion_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    client = MagicMock()
    client.files.upload_content_bytes.side_effect = RuntimeError("not found")
    monkeypatch.setattr("save_results.time.sleep", lambda _seconds: None)

    # Act & Assert
    with pytest.raises(RuntimeError, match="not found"):
        _upload_with_retry(client, UploadSpec(b"content", "space", "file", max_retries=2))

    assert client.files.upload_content_bytes.call_count == 2


def test_download_failure_does_not_log_signed_url(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Arrange
    client = MagicMock()
    client.data_modeling.instances.retrieve.return_value.nodes = []
    client.post.return_value.json.return_value = {
        "items": [{"downloadUrl": "https://example.test/file?sig=private-token"}]
    }
    monkeypatch.setattr(runtime, "file_view", object())
    monkeypatch.setattr(
        "save_results._requests.get",
        MagicMock(
            side_effect=requests.ConnectionError("connection failed: https://example.test/file?sig=private-token")
        ),
    )

    # Act
    text, external_id = fetch_summary_text(client, "summary", "space")

    # Assert
    assert text is None
    assert external_id == "summary"
    assert "private-token" not in capsys.readouterr().out


def test_podcast_ids_match_the_app_for_a_known_summary():
    # Arrange
    # Act
    script_id, audio_id = podcast_external_ids(
        PodcastIdentity(source_summary_id="ops_summary_x", start_date="", end_date="", prefix="ops_podcast_")
    )
    # Assert
    assert script_id == "ops_podcast_ops_summary_x_script"
    assert audio_id == "ops_podcast_ops_summary_x_audio"


def test_timestamp_fallback_keeps_the_podcast_prefix():
    # Arrange
    moment = datetime(2026, 10, 28, 12, 0, 0, tzinfo=UTC)
    # Act
    script_id, audio_id = podcast_external_ids(
        PodcastIdentity(
            source_summary_id=None,
            start_date="2026-10-01",
            end_date="2026-10-07",
            prefix="ops_podcast_",
            now=moment,
        )
    )
    # Assert
    assert script_id == "ops_podcast_ops_summary_2026-10-01_2026-10-07_20261028_120000_script"
    assert audio_id == "ops_podcast_ops_summary_2026-10-01_2026-10-07_20261028_120000_audio"


def test_save_writes_prefixed_ids_into_the_summary_space(monkeypatch):
    # Arrange
    runtime.summary_space = "ops_summaries"
    runtime.podcast_prefix = "ops_podcast_"
    applied: list[dict] = []

    class FakeApply:
        def __init__(self, **kwargs):
            applied.append(kwargs)

    monkeypatch.setattr(
        "cognite.client.data_classes.data_modeling.cdm.v1.CogniteFileApply",
        FakeApply,
    )
    monkeypatch.setattr("save_results.ensure_space_exists", lambda _client, _space: None)
    monkeypatch.setattr("save_results._upload_with_retry", lambda *_args, **_kwargs: None)

    client = SimpleNamespace(config=SimpleNamespace(project="demo"))
    client.data_modeling = SimpleNamespace(instances=SimpleNamespace(apply=lambda *_a, **_k: None))

    # Act
    result = save_podcast_to_cdf(
        client,
        PodcastSaveRequest(script="hello", source_summary_id="ops_summary_x"),
    )

    # Assert
    assert result["script_external_id"] == "ops_podcast_ops_summary_x_script"
    assert applied[0]["space"] == "ops_summaries"
    assert applied[0]["external_id"] == "ops_podcast_ops_summary_x_script"


def test_save_podcast_uploads_audio_and_returns_fusion_link(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    monkeypatch.setattr(runtime, "summary_space", "summaries")
    monkeypatch.setattr(runtime, "podcast_prefix", "podcast_")
    monkeypatch.setattr("save_results.ensure_space_exists", MagicMock())
    client = MagicMock()
    client.config.project = "test-project"
    client.config.base_url = "https://example.cognitedata.com"
    client.files.upload_content_bytes.return_value = SimpleNamespace(id=42)

    # Act
    result = save_podcast_to_cdf(
        client,
        PodcastSaveRequest(
            script="spoken",
            audio_bytes=b"audio",
            source_summary_id="summary-id",
            fusion_domain="fusion.example.test",
        ),
    )

    # Assert
    assert result == {
        "script_external_id": "podcast_summary-id_script",
        "audio_external_id": "podcast_summary-id_audio",
        "audio_file_id": 42,
        "fusion_url": "https://fusion.example.test/test-project/search/file/42?"
        "cluster=example.cognitedata.com&workspace=industrial-tools",
    }
    assert client.files.upload_content_bytes.call_args_list == [
        call(content=b"spoken", instance_id=("summaries", "podcast_summary-id_script")),
        call(content=b"audio", instance_id=("summaries", "podcast_summary-id_audio")),
    ]
    audio_node = client.data_modeling.instances.apply.call_args_list[1].args[0]
    assert audio_node.external_id == "podcast_summary-id_audio"
    assert audio_node.space == "summaries"
    assert audio_node.mime_type == "audio/mpeg"
    assert audio_node.description == "Podcast audio for summary summary-id"


def test_find_latest_summary_ignores_non_summaries():
    # Arrange
    summary_runtime.operation_summary_prefix = "ops_summary_"
    client = _ListingClient(
        [
            SimpleNamespace(external_id="ops_podcast_ops_summary_x_audio", created_time=3),
            SimpleNamespace(external_id="test_report_1", created_time=2),
        ]
    )

    # Act & Assert
    assert _find_latest_summary(client, "ops_summaries", file_view="view") is None
    assert client.list_kwargs["limit"] == 1
    assert client.list_kwargs["sort"] == [{"property": ["node", "createdTime"], "direction": "descending"}]


def test_find_latest_summary_returns_a_prefixed_node():
    # Arrange
    summary_runtime.operation_summary_prefix = "ops_summary_"
    client = _ListingClient([SimpleNamespace(external_id="ops_summary_latest", created_time=9)])
    # Act & Assert
    assert _find_latest_summary(client, "ops_summaries", file_view="view") == "ops_summary_latest"


def test_fetch_summary_text_prefers_source_context_over_description(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    file_view = ViewId(space="cdf_cdm", external_id="CogniteFile", version="v1")
    monkeypatch.setattr(runtime, "file_view", file_view)

    full_markdown = "# Operations Summary\n\n## Assets\n- Main Feed Pump 101 underwent overhaul.\n"
    short_desc = "OPS:11111\nOperations summary, Nov 1\u201324, 2026. Content types: Assets"
    node = SimpleNamespace(
        properties={
            file_view: {
                "description": short_desc,
                "sourceContext": full_markdown,
            }
        }
    )
    client = MagicMock()
    client.config.project = "demo-proj"
    client.data_modeling.instances.retrieve.return_value = SimpleNamespace(nodes=[node])

    # Act
    text, ext_id = fetch_summary_text(client, "ops_summary_2026-11-01_2026-11-24_1", "ops_summaries")

    # Assert
    assert text == full_markdown
    assert ext_id == "ops_summary_2026-11-01_2026-11-24_1"


def test_fetch_summary_text_falls_back_to_description_when_source_context_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    file_view = ViewId(space="cdf_cdm", external_id="CogniteFile", version="v1")
    monkeypatch.setattr(runtime, "file_view", file_view)

    legacy_markdown = "# Legacy Summary\n\n- Stored in description."
    node = SimpleNamespace(
        properties={
            file_view: {
                "description": legacy_markdown,
                "sourceContext": "   ",
            }
        }
    )
    client = MagicMock()
    client.config.project = "demo-proj"
    client.data_modeling.instances.retrieve.return_value = SimpleNamespace(nodes=[node])

    # Act
    text, ext_id = fetch_summary_text(client, "ops_summary_legacy", "ops_summaries")

    # Assert
    assert text == legacy_markdown
    assert ext_id == "ops_summary_legacy"


class _ListingClient:
    def __init__(self, nodes):
        self._nodes = nodes
        self.list_kwargs = None
        self.data_modeling = self
        self.instances = self

    def list(self, **kwargs):
        self.list_kwargs = kwargs
        summary_filter = kwargs["filter"]
        dumped = summary_filter.dump() if hasattr(summary_filter, "dump") else {}
        text = str(dumped) + str(summary_filter)
        if "ops_summary_" not in text:
            return self._nodes
        return [node for node in self._nodes if (node.external_id or "").startswith("ops_summary_")]
