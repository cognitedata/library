from unittest.mock import MagicMock

import pdf_generation
import pytest
from cognite.client.data_classes.data_modeling import NodeId
from pdf_generation import (
    SummaryDocument,
    _infer_fusion_domain,
    generate_pdf_from_markdown_in_memory,
    save_summary_to_cdf,
)
from reportlab.platypus import Flowable, Paragraph, SimpleDocTemplate, Table


def test_infer_fusion_domain_exact_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert _infer_fusion_domain("plain", "api.cognitedata.com", "") == "fusion.cognite.com"


def test_infer_fusion_domain_rejects_lookalike_cluster_host() -> None:
    # Arrange
    # Act & Assert
    assert _infer_fusion_domain("plain", "evil-api.cognitedata.com.attacker.io", "") is None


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
        save_summary_to_cdf(
            client,
            SummaryDocument(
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
        save_summary_to_cdf(
            client,
            SummaryDocument(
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


def test_generate_pdf_renders_pipe_table_as_table_flowable(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    captured_story: list[Flowable] = []
    original_build = SimpleDocTemplate.build

    def capture_build(self: SimpleDocTemplate, flowables: list[Flowable], *args: object, **kwargs: object) -> None:
        captured_story.extend(flowables)
        original_build(self, flowables, *args, **kwargs)

    monkeypatch.setattr(SimpleDocTemplate, "build", capture_build)

    markdown = "\n".join(
        [
            "# Operations Report",
            "",
            "| Asset | Status | Notes |",
            "| --- | --- | --- |",
            "| Pump A & B | **OK** | Temp < 50C |",
            "| Valve 2 | Open |",
            "",
            "Trailing summary paragraph.",
        ]
    )

    # Act
    pdf_bytes = generate_pdf_from_markdown_in_memory(markdown, "report.pdf")

    # Assert
    assert pdf_bytes.startswith(b"%PDF")
    tables = [flowable for flowable in captured_story if isinstance(flowable, Table)]
    assert len(tables) == 1
    table = tables[0]
    assert table.repeatRows == 1
    # Header + 2 data rows (separator dropped), short row padded to 3 columns
    assert table._nrows == 3
    assert table._ncols == 3
    for row in table._cellvalues:
        assert len(row) == 3
        for cell in row:
            cell_flowable = cell[0] if isinstance(cell, tuple) else cell
            assert isinstance(cell_flowable, Paragraph)

    # Non-table paragraphs remain and do not include raw pipe-table rows
    paragraphs = [flowable for flowable in captured_story if isinstance(flowable, Paragraph)]
    paragraph_texts = [p.text for p in paragraphs]
    assert "Operations Report" in paragraph_texts
    assert "Trailing summary paragraph." in paragraph_texts
    assert not any("|" in text for text in paragraph_texts)


def test_generate_pdf_non_table_content_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    captured_story: list[Flowable] = []
    original_build = SimpleDocTemplate.build

    def capture_build(self: SimpleDocTemplate, flowables: list[Flowable], *args: object, **kwargs: object) -> None:
        captured_story.extend(flowables)
        original_build(self, flowables, *args, **kwargs)

    monkeypatch.setattr(SimpleDocTemplate, "build", capture_build)

    markdown = "# Title\n\n## Section\n- Item one\n\nClosing note."

    # Act
    pdf_bytes = generate_pdf_from_markdown_in_memory(markdown, "plain.pdf")

    # Assert
    assert pdf_bytes.startswith(b"%PDF")
    assert not any(isinstance(flowable, Table) for flowable in captured_story)
    paragraphs = [flowable for flowable in captured_story if isinstance(flowable, Paragraph)]
    paragraph_texts = [p.text for p in paragraphs]
    assert "Title" in paragraph_texts
    assert "Section" in paragraph_texts
    assert "Item one" in paragraph_texts
    assert "Closing note." in paragraph_texts
