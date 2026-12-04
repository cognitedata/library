from unittest.mock import MagicMock

import pdf_generation
import pytest
from cognite.client.data_classes.data_modeling import NodeId


def test_infer_fusion_domain_exact_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert pdf_generation._infer_fusion_domain("plain", "api.cognitedata.com", "") == "fusion.cognite.com"


def test_infer_fusion_domain_rejects_lookalike_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert pdf_generation._infer_fusion_domain("plain", "evil-api.cognitedata.com.attacker.io", "") is None


def test_save_summary_builds_pdf_before_creating_node(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    client = MagicMock()
    client.config.project = "demo-proj"
    client.config.base_url = "https://bluefield.cognitedata.com"
    client.data_modeling.spaces.retrieve.return_value = MagicMock()
    monkeypatch.setattr(
        pdf_generation,
        "generate_pdf_from_markdown_in_memory",
        MagicMock(side_effect=RuntimeError("PDF build failed")),
    )

    # Act & Assert
    with pytest.raises(RuntimeError, match="PDF build failed"):
        pdf_generation.save_summary_to_cdf(
            client,
            pdf_generation.SummaryDocument(
                summary_text="# Summary\n- All good\n",
                start_date="2026-01-01",
                end_date="2026-01-02",
                generate_pdf=True,
                fusion_domain="example.fusion.cognite.com",
                summary_space="ops_summaries",
                content_types=["assets"],
            ),
        )

    client.data_modeling.instances.apply.assert_not_called()


def test_save_summary_deletes_node_when_upload_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    client = MagicMock()
    client.config.project = "demo-proj"
    client.config.base_url = "https://bluefield.cognitedata.com"
    client.data_modeling.spaces.retrieve.return_value = MagicMock()
    monkeypatch.setattr(pdf_generation, "generate_pdf_from_markdown_in_memory", MagicMock(return_value=b"%PDF-1.4"))
    client.files.upload_content_bytes.side_effect = RuntimeError("Upload 500")

    # Act & Assert
    with pytest.raises(RuntimeError, match="Upload 500"):
        pdf_generation.save_summary_to_cdf(
            client,
            pdf_generation.SummaryDocument(
                summary_text="# Summary\n- All good\n",
                start_date="2026-01-01",
                end_date="2026-01-02",
                generate_pdf=True,
                fusion_domain="example.fusion.cognite.com",
                summary_space="ops_summaries",
                content_types=["assets"],
            ),
        )

    applied_node = client.data_modeling.instances.apply.call_args.args[0]
    client.data_modeling.instances.delete.assert_called_once_with(NodeId("ops_summaries", applied_node.external_id))
