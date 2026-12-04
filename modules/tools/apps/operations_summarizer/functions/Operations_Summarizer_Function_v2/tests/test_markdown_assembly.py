"""Characterize the generated summary markdown before changing its inputs."""

from datetime import date

from markdown_assembly import SummaryMarkdownOptions, compile_summary_markdown


def test_assembles_sections_and_completeness_warning() -> None:
    # Arrange
    parts = ["## Assets (2)\nasset details", "## Work Orders\n\nwork details", "## Files (1)\nfile details"]

    # Act
    markdown = compile_summary_markdown(
        parts, SummaryMarkdownOptions(date(2026, 1, 1), date(2026, 1, 7), truncation_warnings=["assets: capped"])
    )

    # Assert
    assert markdown == (
        "# Operation Summary\n"
        "Summary period: 2026-01-01 to 2026-01-07\n\n"
        "> **Data completeness:** Some data types hit the instance cap and may be incomplete:\n"
        "> - assets: capped\n\n"
        "## Work orders\n\nwork details\n\n"
        "## New instances\n\n"
        "### Assets (2)\nasset details\n\n"
        "### Files (1)\nfile details\n"
    )


def test_excludes_work_orders_when_disabled() -> None:
    # Arrange
    parts = ["## Work orders\n\nwork details", "## Assets (1)\nasset details"]

    # Act
    markdown = compile_summary_markdown(
        parts, SummaryMarkdownOptions(date(2026, 1, 1), date(2026, 1, 2), include_work_orders=False)
    )

    # Assert
    assert markdown == (
        "# Operation Summary\n"
        "Summary period: 2026-01-01 to 2026-01-02\n\n"
        "## New instances\n\n"
        "### Assets (1)\nasset details\n"
    )
