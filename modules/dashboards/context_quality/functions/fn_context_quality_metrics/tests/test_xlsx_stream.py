"""The workbook writer that streams each sheet into a compressed zip, checked by reading the files back, by their
structure, and against what xlsxwriter (which Excel is known to open) writes for the same sheet."""

import re
import tracemalloc
import zipfile
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

import pytest
import xlsxwriter
from cq.xlsx_stream import Head, SheetSpec, clean_text, write_workbook

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"
NS = {"m": MAIN, "r": REL}


def sheet(
    title: str,
    rows: Sequence[Sequence[str | int]],
    *,
    columns: int | None = None,
    header: bool = False,
    widths: Sequence[tuple[int, int, float]] = (),
    done: list[str] | None = None,
) -> SheetSpec:
    """A sheet of `rows`; the first row is a styled header, frozen and filtered, when `header` is set."""
    shown = [tuple(Head(cell) for cell in rows[0]), *rows[1:]] if header and rows else list(rows)
    return SheetSpec(
        title=title,
        rows=lambda: iter(shown),
        row_count=len(shown),
        columns=columns if columns is not None else max((len(row) for row in shown), default=1),
        header=header,
        widths=tuple(widths),
        done=None if done is None else (lambda: done.append(title)),
    )


def read(path: Path) -> dict[str, list[list[str]]]:
    """The sheets of a workbook as rows of text, read as any reader would: by the relationships, not by position."""
    book = zipfile.ZipFile(path)
    workbook = ElementTree.fromstring(book.read("xl/workbook.xml"))  # noqa: S314 - the file this test just wrote
    rels = ElementTree.fromstring(book.read("xl/_rels/workbook.xml.rels"))  # noqa: S314
    target = {rel.attrib["Id"]: rel.attrib["Target"] for rel in rels}
    out: dict[str, list[list[str]]] = {}
    for entry in workbook.find("m:sheets", NS):  # type: ignore[union-attr]
        root = ElementTree.fromstring(  # noqa: S314
            book.read("xl/" + target[entry.attrib[f"{{{REL}}}id"]])
        )
        rows: list[list[str]] = []
        for row in root.iter(f"{{{MAIN}}}row"):
            cells: dict[int, str] = {}
            for cell in row:
                column = ord(cell.attrib["r"].rstrip("0123456789")) - ord("A")
                if cell.attrib.get("t") == "inlineStr":
                    cells[column] = "".join(t.text or "" for t in cell.iter(f"{{{MAIN}}}t"))
                else:
                    cells[column] = cell.find("m:v", NS).text or ""  # type: ignore[union-attr]
            rows.append([cells.get(i, "") for i in range(max(cells) + 1)] if cells else [])
        out[entry.attrib["name"]] = rows
    return out


def xml(path: Path, part: str) -> ElementTree.Element:
    return ElementTree.fromstring(zipfile.ZipFile(path).read(part))  # noqa: S314 - the file this test just wrote


def test_the_sheets_rows_and_numbers_are_read_back_as_written(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(
        path,
        [
            sheet("Summary", [("Metric", "Eligible"), ("Assets with a parent", 10), (), ("Run r1",)], header=True),
            sheet("Orphan assets", [("Name", "External ID"), ("Pump", "a1"), ("", "a2")], header=True),
        ],
    )

    assert read(path) == {
        "Summary": [["Metric", "Eligible"], ["Assets with a parent", "10"], ["Run r1"]],  # an empty row is not written
        "Orphan assets": [["Name", "External ID"], ["Pump", "a1"], ["", "a2"]],
    }


def test_a_row_number_is_kept_when_an_empty_row_is_skipped(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(path, [sheet("S", [("a",), (), ("c",)])])

    cells = [cell.attrib["r"] for cell in xml(path, "xl/worksheets/sheet1.xml").iter(f"{{{MAIN}}}c")]
    assert cells == ["A1", "A3"]


@pytest.mark.parametrize(
    ("text", "written"),
    [
        ("R&D <pumps> \"a\" 'b'", "R&D <pumps> \"a\" 'b'"),
        ("line one\nline two\ttabbed", "line one\nline two\ttabbed"),
        ("  padded  ", "  padded  "),
        ("bell\x07 null\x00 esc\x1b", "bell_x0007_ null_x0000_ esc_x001B_"),
        ("a literal _x0041_ is not a character", "a literal _x005F_x0041_ is not a character"),
        ("lone surrogate \ud800 and ￾", "lone surrogate _xD800_ and _xFFFE_"),
        ("日本語 ✓", "日本語 ✓"),
        ("x" * 40_000, "x" * 32_767),  # a cell holds at most 32,767 characters
    ],
)
def test_text_is_written_so_that_excel_reads_it_back_as_it_was(tmp_path: Path, text: str, written: str) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(path, [sheet("S", [(text,)])])

    assert clean_text(text) == written
    (cell,) = xml(path, "xl/worksheets/sheet1.xml").iter(f"{{{MAIN}}}t")  # well formed, whatever the text held
    assert cell.text == written
    assert cell.attrib["{http://www.w3.org/XML/1998/namespace}space"] == "preserve"


def test_a_header_is_styled_frozen_and_filtered_and_its_range_is_that_of_the_rows(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(path, [sheet("Orphans", [("Name", "Id"), ("a", "1"), ("b", "2")], header=True)])

    root = xml(path, "xl/worksheets/sheet1.xml")
    assert root.find("m:dimension", NS).attrib == {"ref": "A1:B3"}  # type: ignore[union-attr]
    pane = root.find("m:sheetViews/m:sheetView/m:pane", NS)
    assert pane is not None
    assert (pane.attrib["ySplit"], pane.attrib["topLeftCell"], pane.attrib["state"]) == ("1", "A2", "frozen")
    assert root.find("m:autoFilter", NS).attrib == {"ref": "A1:B3"}  # type: ignore[union-attr]
    header_cells = root.findall("m:sheetData/m:row", NS)[0].findall("m:c", NS)
    assert [cell.attrib.get("s") for cell in header_cells] == ["1", "1"]
    body_cells = root.findall("m:sheetData/m:row", NS)[1].findall("m:c", NS)
    assert [cell.attrib.get("s") for cell in body_cells] == [None, None]
    name = xml(path, "xl/workbook.xml").find("m:definedNames/m:definedName", NS)
    assert name is not None
    assert name.attrib == {"name": "_xlnm._FilterDatabase", "localSheetId": "0", "hidden": "1"}
    assert name.text == "'Orphans'!$A$1:$B$3"


def test_a_sheet_without_a_header_has_no_filter_and_nothing_frozen(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(path, [sheet("Plain", [("a",), ("b",)])])

    root = xml(path, "xl/worksheets/sheet1.xml")
    assert root.find("m:autoFilter", NS) is None
    assert root.find("m:sheetViews/m:sheetView/m:pane", NS) is None
    assert xml(path, "xl/workbook.xml").find("m:definedNames", NS) is None


def test_every_part_is_declared_and_every_relationship_leads_to_a_part(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"
    write_workbook(path, [sheet("One", [("a",)]), sheet("Two", [("b",)], header=True)])
    book = zipfile.ZipFile(path)
    names = set(book.namelist())

    for name in names:  # every part is well formed
        ElementTree.fromstring(book.read(name))  # noqa: S314 - the file this test just wrote
    declared = xml(path, "[Content_Types].xml")
    overrides = {e.attrib["PartName"].lstrip("/") for e in declared if e.tag.endswith("Override")}
    defaults = {e.attrib["Extension"] for e in declared if e.tag.endswith("Default")}
    assert all(
        name in overrides or name.rsplit(".", 1)[-1] in defaults for name in names if name != "[Content_Types].xml"
    )
    assert {"xl/workbook.xml", "xl/styles.xml", "xl/worksheets/sheet1.xml", "xl/worksheets/sheet2.xml"} <= overrides
    for rels_part, base in (("_rels/.rels", ""), ("xl/_rels/workbook.xml.rels", "xl/")):
        for rel in xml(path, rels_part):
            assert base + rel.attrib["Target"] in names
    assert names == set(book.namelist())
    assert len(book.namelist()) == len(names)  # no part is written twice
    assert book.testzip() is None


def test_the_file_is_compressed(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"

    write_workbook(path, [sheet("S", [("x" * 100, "y" * 100)] * 1000)])

    infos = zipfile.ZipFile(path).infolist()
    assert {info.compress_type for info in infos} == {zipfile.ZIP_DEFLATED}
    (sheet_info,) = [info for info in infos if info.filename == "xl/worksheets/sheet1.xml"]
    assert sheet_info.compress_size * 20 < sheet_info.file_size


@pytest.mark.parametrize(
    "title",
    ["", "x" * 32, "a/b", "a\\b", "a?b", "a*b", "a:b", "a[b", "a]b", "'quoted", "quoted'", "History", "history"],
)
def test_a_sheet_name_excel_would_reject_is_refused(tmp_path: Path, title: str) -> None:
    with pytest.raises(ValueError, match="sheet name"):
        write_workbook(tmp_path / "book.xlsx", [sheet(title, [("a",)])])


def test_two_sheets_cannot_share_a_name_even_in_another_case(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="twice"):
        write_workbook(tmp_path / "book.xlsx", [sheet("Files", [("a",)]), sheet("FILES", [("b",)])])


def test_a_sheet_that_gave_other_rows_than_it_said_is_an_error(tmp_path: Path) -> None:
    spec = SheetSpec("S", rows=lambda: iter([("a",), ("b",)]), row_count=3, columns=1, header=False, widths=())

    with pytest.raises(ValueError, match=r"2 rows.*3"):
        write_workbook(tmp_path / "book.xlsx", [spec])


def test_each_sheets_source_is_released_as_soon_as_the_sheet_is_written(tmp_path: Path) -> None:
    order: list[str] = []
    seen: list[list[str]] = []

    def rows_of(title: str) -> Iterator[tuple[str]]:
        seen.append(list(order))  # what had been released when this sheet began
        yield (title,)

    specs = [
        SheetSpec(
            title,
            rows=lambda title=title: rows_of(title),
            row_count=1,
            columns=1,
            header=False,
            widths=(),
            done=lambda title=title: order.append(title),
        )
        for title in ("One", "Two", "Three")
    ]

    write_workbook(tmp_path / "book.xlsx", specs)

    assert seen == [[], ["One"], ["One", "Two"]]
    assert order == ["One", "Two", "Three"]


def test_rows_are_streamed_and_never_held(tmp_path: Path) -> None:
    def rows() -> Iterator[tuple[str, str, str]]:
        for n in range(150_000):
            yield (f"Pump {n}", f"equipment_external_id_{n:08d}", "inst_site_north_data")

    spec = SheetSpec("Big", rows=rows, row_count=150_000, columns=3, header=False, widths=())
    tracemalloc.start()
    try:
        write_workbook(tmp_path / "book.xlsx", [spec])
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert peak < 20_000_000  # 150,000 rows held as text would take more than that
    assert (tmp_path / "book.xlsx").stat().st_size < 150_000 * 40  # about 31 bytes a row on disk


# -------------------------------------------------- the same sheet as xlsxwriter, which Excel opens, writes it


def test_the_structure_is_what_xlsxwriter_writes_for_the_same_sheet(tmp_path: Path) -> None:
    rows = [("Name", "External ID", "Space", "Facility"), ("Pump", "a1", "sp", "North"), ("Valve", "a2", "sp", "South")]
    ours, theirs = tmp_path / "ours.xlsx", tmp_path / "theirs.xlsx"
    write_workbook(
        ours,
        [sheet("Orphan assets", rows, header=True, widths=[(1, 2, 34), (3, 4, 26)])],
    )
    book = xlsxwriter.Workbook(str(theirs))
    reference = book.add_worksheet("Orphan assets")
    reference.write_row(0, 0, rows[0])
    reference.freeze_panes(1, 0)
    reference.set_column(0, 1, 34)
    reference.set_column(2, 3, 26)
    for number, row in enumerate(rows[1:], start=1):
        reference.write_row(number, 0, row)
    reference.autofilter(0, 0, len(rows) - 1, 3)
    book.close()

    def shape(path: Path) -> dict[str, Any]:
        root = xml(path, "xl/worksheets/sheet1.xml")
        pane = root.find("m:sheetViews/m:sheetView/m:pane", NS)
        name = xml(path, "xl/workbook.xml").find("m:definedNames/m:definedName", NS)
        return {
            "order": [re.sub(r"\{.*\}", "", child.tag) for child in root],
            "dimension": root.find("m:dimension", NS).attrib,  # type: ignore[union-attr]
            "pane": None if pane is None else dict(pane.attrib),
            "cols": [dict(col.attrib) for col in root.findall("m:cols/m:col", NS)],
            "filter": root.find("m:autoFilter", NS).attrib,  # type: ignore[union-attr]
            "defined": None if name is None else (dict(name.attrib), name.text),
            "sheet": dict(xml(path, "xl/workbook.xml").find("m:sheets/m:sheet", NS).attrib),  # type: ignore[union-attr]
        }

    mine, expected = shape(ours), shape(theirs)
    for key in ("dimension", "cols", "filter", "defined"):
        assert mine[key] == expected[key], key
    # the order of the elements matters to Excel: ours must be a subsequence of the order it is known to accept
    known = list(expected["order"])
    assert [name for name in mine["order"] if name in known] == [name for name in known if name in mine["order"]]
    assert mine["pane"]["ySplit"] == expected["pane"]["ySplit"]
    assert mine["pane"]["topLeftCell"] == expected["pane"]["topLeftCell"]
    assert mine["pane"]["state"] == expected["pane"]["state"]
