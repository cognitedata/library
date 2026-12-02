"""Writes an Excel workbook straight into a compressed zip, one sheet at a time, from rows that are never all held.

An `.xlsx` file is a zip of XML parts. xlsxwriter's low-memory mode spools each sheet's rows to a plain-text file on the
disk (about 500 bytes a row) and only compresses them when the workbook is closed, so the disk it needs is many times
the size of the finished file (about 30 bytes a row). This writes each sheet's XML into the zip as it goes, so the
disk holds the compressed file and nothing else.

It writes what the export needs and no more: text and whole numbers, a styled header row that is frozen and filtered,
and column widths. The parts are those xlsxwriter writes for the same sheet (a test compares them), because Excel is
stricter than the libraries that read workbooks: a part that is out of order, or a character that must be escaped, makes
it offer to repair the file.
"""

import re
import time
import zipfile
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from xml.sax.saxutils import escape

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
PACKAGE_REL = "http://schemas.openxmlformats.org/package/2006/relationships"
DECLARATION = '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'

# An Excel cell holds at most this many characters.
MAX_CELL_CHARS = 32_767
MAX_SHEET_NAME = 31
_BAD_SHEET_CHARS = frozenset("[]:*?/\\")
_RESERVED_SHEET_NAME = "history"
MAX_COLUMNS = 26  # the cells are named A..Z
ROWS_PER_WRITE = 2000

# What an XML part must not hold, as the hexadecimal of the character, and what looks like an escape already.
_NOT_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff￾￿]")
_LOOKS_ESCAPED = re.compile("(_x[0-9a-fA-F]{4}_)")


class Head(str):
    """A cell of a header row: it is written in the header's style."""


type Cell = str | int
type Row = Sequence[Cell]


@dataclass(frozen=True)
class SheetSpec:
    """A sheet to write. `rows` gives its rows (the header, if any, first) and is called once, when the sheet is
    written; `row_count` says how many it gives, which the sheet's range and filter need before the rows are written.
    `widths` are (first column, last column, width in characters), the columns counted from 1. `header` says that the
    first row is a header to freeze and filter. `done` is called as soon as the sheet is written, to release its source.
    """

    title: str
    rows: Callable[[], Iterator[Row]]
    row_count: int
    columns: int
    header: bool
    widths: Sequence[tuple[int, int, float]]
    done: Callable[[], None] | None = None


def clean_text(text: str) -> str:
    """`text` as it is written into a cell: cut to what a cell holds, with the characters XML cannot hold written as
    `_xHHHH_` (which Excel reads back as the character) and a text that looks like such an escape protected."""
    text = _LOOKS_ESCAPED.sub(r"_x005F\1", text[:MAX_CELL_CHARS])
    return _NOT_XML.sub(lambda match: f"_x{ord(match.group()):04X}_", text)


def _check_names(sheets: Sequence[SheetSpec]) -> None:
    seen: set[str] = set()
    for spec in sheets:
        title = spec.title
        if (
            not title
            or len(title) > MAX_SHEET_NAME
            or any(char in _BAD_SHEET_CHARS for char in title)
            or title.startswith("'")
            or title.endswith("'")
            or title.lower() == _RESERVED_SHEET_NAME
        ):
            raise ValueError(f"Excel does not accept {title!r} as a sheet name")
        if title.lower() in seen:
            raise ValueError(f"The sheet name {title!r} is used twice (Excel does not tell upper and lower case apart)")
        seen.add(title.lower())
        if not 1 <= spec.columns <= MAX_COLUMNS:
            raise ValueError(f"The sheet {title!r} has {spec.columns} columns; it can have 1 to {MAX_COLUMNS}")


def _file_width(characters: float) -> str:
    """A column's width in characters as the file stores it: the pixels of a cell of that many digits of the default
    font (7 pixels each) plus its padding, converted back. It is what xlsxwriter writes, and what Excel shows."""
    pixels = int(characters * 7 + 0.5) + 5
    return f"{int(pixels / 7 * 256) / 256:.16g}"


def _range(columns: int, rows: int) -> str:
    return f"A1:{chr(ord('A') + columns - 1)}{max(rows, 1)}" if rows > 1 or columns > 1 else "A1"


def _cell(column: int, row: int, value: Cell) -> str:
    ref = f"{chr(ord('A') + column)}{row}"
    if isinstance(value, int):
        return f'<c r="{ref}"><v>{value}</v></c>'
    style = ' s="1"' if isinstance(value, Head) else ""
    return f'<c r="{ref}"{style} t="inlineStr"><is><t xml:space="preserve">{escape(clean_text(value))}</t></is></c>'


def _row(number: int, cells: Row) -> str:
    written = "".join(
        _cell(column, number, value) for column, value in enumerate(cells) if value != "" or isinstance(value, Head)
    )
    return f'<row r="{number}">{written}</row>' if written else ""


def _sheet_head(spec: SheetSpec, first: bool) -> str:
    view = '<sheetView workbookViewId="0"' + (' tabSelected="1"' if first else "") + ">"
    if spec.header:
        view += (
            '<pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/><selection pane="bottomLeft"/>'
        )
    cols = "".join(
        f'<col min="{low}" max="{high}" width="{_file_width(width)}" customWidth="1"/>'
        for low, high, width in spec.widths
    )
    return (
        f'{DECLARATION}<worksheet xmlns="{MAIN}" xmlns:r="{REL}">'
        f'<dimension ref="{_range(spec.columns, spec.row_count)}"/>'
        f"<sheetViews>{view}</sheetView></sheetViews>"
        '<sheetFormatPr defaultRowHeight="15"/>'
        f"{f'<cols>{cols}</cols>' if cols else ''}<sheetData>"
    )


def _sheet_tail(spec: SheetSpec) -> str:
    filtered = f'<autoFilter ref="{_range(spec.columns, spec.row_count)}"/>' if spec.header and spec.row_count else ""
    return f"</sheetData>{filtered}</worksheet>"


def _write_sheet(archive: zipfile.ZipFile, name: str, spec: SheetSpec, first: bool) -> None:
    info = zipfile.ZipInfo(name, time.localtime()[:6])
    info.compress_type = zipfile.ZIP_DEFLATED  # a ZipInfo that is given is stored as it says, not as the archive does
    with archive.open(info, "w") as entry:
        entry.write(_sheet_head(spec, first).encode("utf-8"))
        buffered: list[str] = []
        written = 0
        for number, cells in enumerate(spec.rows(), start=1):
            buffered.append(_row(number, cells))
            written = number
            if len(buffered) >= ROWS_PER_WRITE:
                entry.write("".join(buffered).encode("utf-8"))
                buffered.clear()
        entry.write(("".join(buffered) + _sheet_tail(spec)).encode("utf-8"))
    if written != spec.row_count:
        raise ValueError(f"The sheet {spec.title!r} gave {written} rows, not the {spec.row_count} it said")
    if spec.done is not None:
        spec.done()


def _content_types(count: int) -> str:
    sheets = "".join(
        f'<Override PartName="/xl/worksheets/sheet{n}.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        for n in range(1, count + 1)
    )
    return (
        f'{DECLARATION}<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        f"{sheets}"
        '<Override PartName="/xl/styles.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        "</Types>"
    )


def _package_rels() -> str:
    return (
        f'{DECLARATION}<Relationships xmlns="{PACKAGE_REL}">'
        f'<Relationship Id="rId1" Type="{REL}/officeDocument" Target="xl/workbook.xml"/></Relationships>'
    )


def _workbook(sheets: Sequence[SheetSpec]) -> str:
    entries = "".join(
        f'<sheet name="{escape(spec.title, {chr(34): "&quot;"})}" sheetId="{n}" r:id="rId{n}"/>'
        for n, spec in enumerate(sheets, start=1)
    )
    names = "".join(
        f'<definedName name="_xlnm._FilterDatabase" localSheetId="{index}" hidden="1">'
        f"{escape(_quoted(spec.title))}!$A$1:${chr(ord('A') + spec.columns - 1)}${spec.row_count}</definedName>"
        for index, spec in enumerate(sheets)
        if spec.header and spec.row_count
    )
    return (
        f'{DECLARATION}<workbook xmlns="{MAIN}" xmlns:r="{REL}">'
        f'<bookViews><workbookView xWindow="240" yWindow="15" windowWidth="16095" windowHeight="9660"/></bookViews>'
        f"<sheets>{entries}</sheets>{f'<definedNames>{names}</definedNames>' if names else ''}</workbook>"
    )


def _quoted(title: str) -> str:
    return "'" + title.replace("'", "''") + "'"


def _workbook_rels(count: int) -> str:
    sheets = "".join(
        f'<Relationship Id="rId{n}" Type="{REL}/worksheet" Target="worksheets/sheet{n}.xml"/>'
        for n in range(1, count + 1)
    )
    return (
        f'{DECLARATION}<Relationships xmlns="{PACKAGE_REL}">{sheets}'
        f'<Relationship Id="rId{count + 1}" Type="{REL}/styles" Target="styles.xml"/></Relationships>'
    )


# Style 0 is a plain cell; style 1 is the header: bold, grey, with a line under it.
_STYLES = (
    f'{DECLARATION}<styleSheet xmlns="{MAIN}">'
    '<fonts count="2"><font><sz val="11"/><name val="Calibri"/><family val="2"/></font>'
    '<font><b/><sz val="11"/><name val="Calibri"/><family val="2"/></font></fonts>'
    '<fills count="3"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill>'
    '<fill><patternFill patternType="solid"><fgColor rgb="FFE4E6E8"/><bgColor indexed="64"/></patternFill></fill></fills>'
    '<borders count="2"><border><left/><right/><top/><bottom/><diagonal/></border>'
    '<border><left/><right/><top/><bottom style="thin"><color auto="1"/></bottom><diagonal/></border></borders>'
    '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
    '<cellXfs count="2"><xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
    '<xf numFmtId="0" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1"/></cellXfs>'
    '<cellStyles count="1"><cellStyle name="Normal" xfId="0" builtinId="0"/></cellStyles>'
    "</styleSheet>"
)


def write_workbook(path: str | Path, sheets: Sequence[SheetSpec]) -> None:
    """Writes the workbook of `sheets` to `path`, one sheet at a time. The disk holds the compressed file only."""
    if not sheets:
        raise ValueError("A workbook needs at least one sheet")
    _check_names(sheets)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, allowZip64=True) as archive:
        archive.writestr("[Content_Types].xml", _content_types(len(sheets)))
        archive.writestr("_rels/.rels", _package_rels())
        archive.writestr("xl/workbook.xml", _workbook(sheets))
        archive.writestr("xl/_rels/workbook.xml.rels", _workbook_rels(len(sheets)))
        archive.writestr("xl/styles.xml", _STYLES)
        for number, spec in enumerate(sheets, start=1):
            _write_sheet(archive, f"xl/worksheets/sheet{number}.xml", spec, first=number == 1)
