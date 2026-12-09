"""Tests for utility text helpers."""

from utils import strip_html_tags


def test_strip_html_tags_preserves_numeric_inequalities() -> None:
    text = "Alert: pressure < 5 bar and temperature > 80 C on Pump 101."
    cleaned = strip_html_tags(text)
    assert "< 5 bar" in cleaned
    assert "> 80 C" in cleaned


def test_strip_html_tags_removes_real_html_tags() -> None:
    text = "<p><b>Pump 101</b> status is <span class='ok'>normal</span>.</p>"
    cleaned = strip_html_tags(text)
    assert cleaned == "Pump 101 status is normal."


def test_strip_html_tags_preserves_nested_markdown_list_indentation() -> None:
    text = "- Top item\n  - Nested item\n    - Deep nested item"
    cleaned = strip_html_tags(text)
    assert cleaned == "- Top item\n  - Nested item\n    - Deep nested item"
