"""The workbook of every unlinked item of a run: the parts the pieces upload, and the workbook built from them."""

import csv
import io
import json
import os
import tempfile
import time
import zipfile
from datetime import UTC, datetime, timedelta
from typing import Any
from xml.etree import ElementTree

import pytest
from cq import export, runner
from cq.config import build_config
from cq.types import DrillItem

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
RUN = "run-20261013T053425-c2326a"


class File:
    def __init__(self, external_id: str, metadata: dict[str, str] | None = None, created: int = 0) -> None:
        self.external_id, self.metadata, self.created_time = external_id, metadata, created


class FakeFiles:
    """Cognite Files as far as the export uses it."""

    def __init__(self) -> None:
        self.content: dict[str, bytes] = {}
        self.meta: dict[str, dict[str, str]] = {}
        self.created: dict[str, int] = {}
        self.uploads: list[dict[str, Any]] = []

    def upload_bytes(self, content: bytes, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        self.content[external_id], self.meta[external_id] = content, metadata
        self.created.setdefault(external_id, int(datetime.now(UTC).timestamp() * 1000))
        self.uploads.append({"external_id": external_id, **kwargs})

    def upload(self, path: str, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        with open(path, "rb") as handle:
            self.content[external_id] = handle.read()
        self.meta[external_id] = metadata
        self.created.setdefault(external_id, int(datetime.now(UTC).timestamp() * 1000))
        self.uploads.append({"external_id": external_id, **kwargs})

    def retrieve_multiple(self, external_ids: list[str], ignore_unknown_ids: bool = False) -> list[File]:
        return [File(x, self.meta[x]) for x in external_ids if x in self.content]

    def download_bytes(self, external_id: str) -> bytes:
        return self.content[external_id]

    def download_to_path(self, path: str, external_id: str) -> None:
        with open(path, "wb") as handle:
            handle.write(self.content[external_id])

    def delete(self, external_id: list[str], ignore_unknown_ids: bool = False) -> None:
        for x in external_id:
            self.content.pop(x, None)
            self.meta.pop(x, None)

    def list(self, external_id_prefix: str, data_set_ids: list[int], limit: int = 25) -> list[File]:
        return [File(x, self.meta[x], self.created[x]) for x in self.content if x.startswith(external_id_prefix)]


class FakeClient:
    def __init__(self, with_data_set: bool = True) -> None:
        self.files = FakeFiles()
        found = type("DataSet", (), {"id": 77})() if with_data_set else None
        self.data_sets = type("DataSets", (), {"retrieve": lambda _self, external_id: found})()


CFG = build_config({"exportDataSet": "ds_cq"})


def item(metric: str, xid: str, space: str = "sp_a", label: str | None = None, **extra: Any) -> DrillItem:
    base: dict[str, Any] = {
        "metric": metric,
        "dim": "equipment-asset",
        "g": {"unit": space, "facility": "alpha", "div": None, "disc": None, "tier": None},
        "id": xid,
        "label": label,
        "detail": "no linked asset",
        "owner": None,
        "classes": None,
    }
    return {**base, **extra}  # type: ignore[return-value]


def read_workbook(content: bytes) -> dict[str, list[list[str]]]:
    """The sheets of a workbook as lists of rows of text."""
    book = zipfile.ZipFile(io.BytesIO(content))
    workbook = ElementTree.fromstring(  # noqa: S314 - the workbook this test just built
        book.read("xl/workbook.xml")
    )
    names = [sheet.attrib["name"] for sheet in workbook.find("m:sheets", NS)]  # type: ignore[union-attr]
    shared: list[str] = []
    if "xl/sharedStrings.xml" in book.namelist():
        shared = [
            "".join(t.text or "" for t in si.iter(f"{{{NS['m']}}}t"))
            for si in ElementTree.fromstring(  # noqa: S314 - the workbook this test just built
                book.read("xl/sharedStrings.xml")
            )
        ]
    out: dict[str, list[list[str]]] = {}
    for index, name in enumerate(names, start=1):
        sheet = ElementTree.fromstring(  # noqa: S314 - the workbook this test just built
            book.read(f"xl/worksheets/sheet{index}.xml")
        )
        rows = []
        for row in sheet.iter(f"{{{NS['m']}}}row"):
            cells: dict[int, str] = {}  # blank cells are not written, so a cell is placed by its reference
            for cell in row:
                column = ord(cell.attrib["r"].rstrip("0123456789")) - ord("A")
                if cell.attrib.get("t") == "inlineStr":
                    cells[column] = "".join(t.text or "" for t in cell.iter(f"{{{NS['m']}}}t"))
                elif cell.attrib.get("t") == "s":
                    cells[column] = shared[int(cell.find("m:v", NS).text)]  # type: ignore[union-attr, arg-type]
                else:
                    cells[column] = cell.find("m:v", NS).text or ""  # type: ignore[union-attr]
            rows.append([cells.get(i, "") for i in range(max(cells) + 1)] if cells else [])
        out[name] = rows
    return out


def test_every_list_the_function_writes_has_a_sheet() -> None:
    from cq.config import build_config
    from cq.metrics import compute
    from parity_dataset import build_dataset
    from sample_rules import SAMPLE_RESOURCES

    data, latest, now = build_dataset()
    lists = {d["metric"] for d in compute(data, build_config(SAMPLE_RESOURCES), latest, now=now)["drilldown"]}

    assert lists <= set(export.SHEETS)
    assert len({title for title, _ in export.SHEETS.values()}) == len(export.SHEETS)
    assert all(len(title) <= 31 for title, _ in export.SHEETS.values())


def test_an_item_becomes_a_row_of_the_sheet_of_its_list_and_what_has_no_sheet_is_left_out() -> None:
    rows = export.item_rows(
        [
            item("unmatchedWithCandidates", "e1", label="Pump E-1"),
            item("noSheetForThis", "x"),
            item("unlinkedByCategory", "f1", classes={"fileCategory": "Datasheet"}, owner="steward"),
        ]
    )

    assert rows == [
        ("item", "Equipment without asset", "Pump E-1", "e1", "sp_a", "alpha", "no linked asset", "", "", ""),
        (
            "item",
            "Files without asset",
            "",
            "f1",
            "sp_a",
            "alpha",
            "no linked asset",
            "steward",
            "",
            "fileCategory: Datasheet",
        ),
    ]


def test_a_configured_link_gets_a_sheet_named_after_it_that_excel_accepts() -> None:
    gap = {
        "model": "m:M:v1",
        "view": "CogniteAsset",
        "property": "type",
        "space": "sp_a",
        "external_id": "a1",
        "label": "Pump",
    }

    (row,) = export.item_rows([], [gap])

    assert row[1] == "CogniteAsset.type"
    assert export.link_sheet("A" * 40, "p") == ("A" * 40 + ".p")[:31]
    assert export.link_sheet("V:iew", "pr/op") == "V_iew.pr_op"


def test_a_pieces_summary_adds_up_its_rows_per_metric() -> None:
    agg = {
        ("associationRate", "equipment-asset", "sp_a", "alpha", None, None, None, None, None): [10, 8, 2, 0.0],
        ("associationRate", "equipment-asset", "sp_b", "beta", None, None, None, 1, None): [5, 5, 0, 0.0],
        ("serialMfrCompleteness", "equipment-asset", "sp_a", "alpha", None, None, None, None, "serialNumber"): [
            10,
            7,
            3,
            0.0,
        ],
    }

    rows = export.summary_rows(agg)

    assert sorted(rows) == sorted(
        [
            ("summary", "equipment-asset", "associationRate", "", "15", "13", "2", "", "", ""),
            ("summary", "equipment-asset", "serialMfrCompleteness", "serialNumber", "10", "7", "3", "", "", ""),
        ]
    )


def test_a_part_is_a_csv_in_the_data_set_whose_metadata_counts_the_rows_of_each_sheet() -> None:
    client = FakeClient()
    rows = export.item_rows([item("unmatchedWithCandidates", "e1"), item("unmatchedWithCandidates", "e2")])

    export.write_part(client, 77, RUN, 3, rows)  # type: ignore[arg-type]

    name = export.part_external_id(RUN, 3)
    (upload,) = client.files.uploads
    assert (upload["external_id"], upload["data_set_id"], upload["overwrite"]) == (name, 77, True)
    assert json.loads(client.files.meta[name]["sheets"]) == {"Equipment without asset": 2}
    assert len(list(csv.reader(io.StringIO(client.files.content[name].decode())))) == 3  # header and two rows


def parts(client: FakeClient, *pieces: list[tuple[str, ...]]) -> None:
    for index, rows in enumerate(pieces):
        export.write_part(client, 77, RUN, index, rows)  # type: ignore[arg-type]


EQUIPMENT, FILES = "equipment-asset", "files"
RUN2 = "run-20261014T040000-aaaaaa"


def name_of(dimension: str, run: str = RUN, number: int = 1) -> str:
    return export.file_external_id(dimension, run, number)


def files_of(client: FakeClient, dimension: str, run: str | None = None) -> list[str]:
    prefix = f"{export.WORKBOOK_PREFIX}{dimension}-" + (f"{run}-" if run else "")
    return sorted(name for name in client.files.content if name.startswith(prefix) and name.endswith(".xlsx"))


def test_a_dimension_gets_a_file_with_its_summary_and_a_sheet_for_each_of_its_lists() -> None:
    client = FakeClient()
    agg = {("associationRate", "equipment-asset", "sp_a", "alpha", None, None, None, None, None): [10, 8, 2, 0.0]}
    parts(
        client,
        [
            *export.item_rows([item("unmatchedWithCandidates", "e1", label="E-1"), item("unlinkedByCategory", "f1")]),
            *export.summary_rows(agg),
        ],
        export.item_rows([item("unmatchedWithCandidates", "e2", space="sp_b")]),
    )

    out = export.build_workbook(client, CFG, RUN, 2)  # type: ignore[arg-type]

    equipment = read_workbook(client.files.content[name_of(EQUIPMENT)])
    assert list(equipment) == ["Summary", "Equipment without asset"]
    assert [row[1] for row in equipment["Equipment without asset"]] == ["External ID", "e1", "e2"]
    assert equipment["Equipment without asset"][0] == list(export.COLUMNS)
    assert equipment["Summary"][0][:4] == ["Dimension", "Metric", "Field", "Eligible"]
    assert equipment["Summary"][1][:6] == ["Equipment-Asset", "Equipment linked to an asset", "", "10", "8", "2"]
    assert ["Equipment without asset", "2"] in equipment["Summary"]
    files = read_workbook(client.files.content[name_of(FILES)])
    assert [row[1] for row in files["Files without asset"]] == ["External ID", "f1"]
    meta = client.files.meta[name_of(EQUIPMENT)]
    assert (meta["runId"], meta["dimension"], meta["file"], meta["last"]) == (RUN, EQUIPMENT, "1", "true")
    assert json.loads(meta["sheets"]) == {"Equipment without asset": 2}
    assert out["exported"] is True
    assert out["rows"] == 3
    assert out["measured"] == sorted([*export.DIMENSION_ORDER, "configured"])


def test_the_sheets_come_in_the_order_the_summary_lists_them_whatever_order_the_rows_arrive_in() -> None:
    client = FakeClient()
    parts(
        client,
        export.item_rows([item("equipmentMissingManufacturer", "m1")]),
        export.item_rows([item("unmatchedWithCandidates", "e1"), item("equipmentMissingSerial", "s1")]),
    )

    export.build_workbook(client, CFG, RUN, 2, measured={EQUIPMENT})  # type: ignore[arg-type]

    book = read_workbook(client.files.content[name_of(EQUIPMENT)])
    assert list(book) == [
        "Summary",
        "Equipment without asset",
        "Equipment no serial number",
        "Equipment no manufacturer",
    ]
    listed = [row[0] for row in book["Summary"] if row and row[0].startswith("Equipment ")]
    assert listed == list(book)[1:]


def test_a_dimension_with_nothing_to_list_still_gets_a_file_with_its_summary() -> None:
    client = FakeClient()
    parts(client, [])

    out = export.build_workbook(client, CFG, RUN, 1)  # type: ignore[arg-type]

    assert list(read_workbook(client.files.content[name_of(EQUIPMENT)])) == ["Summary"]
    assert len(files_of(client, EQUIPMENT)) == 1
    assert out["rows"] == 0
    assert out["files"] == len(export.DIMENSION_ORDER) + 1


def test_a_file_holds_a_fixed_number_of_rows_and_the_next_file_continues(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(export, "ROWS_PER_FILE", 3)
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", f"e{n}") for n in range(7)]))

    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert files_of(client, EQUIPMENT, RUN) == [name_of(EQUIPMENT, number=n) for n in (1, 2, 3)]
    sheets = [read_workbook(client.files.content[name_of(EQUIPMENT, number=n)]) for n in (1, 2, 3)]
    ids = [[row[1] for row in book["Equipment without asset"][1:]] for book in sheets]
    assert ids == [["e0", "e1", "e2"], ["e3", "e4", "e5"], ["e6"]]
    assert all(book["Equipment without asset"][0] == list(export.COLUMNS) for book in sheets)
    assert [("Summary" in book) for book in sheets] == [True, False, False]
    assert [client.files.meta[name_of(EQUIPMENT, number=n)].get("last") for n in (1, 2, 3)] == [None, None, "true"]


def test_the_disk_holds_one_file_of_a_dimension_at_a_time_however_many_rows_there_are(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(export, "ROWS_PER_FILE", 2)
    client = FakeClient()
    on_disk: list[list[str]] = []
    upload = client.files.upload

    def watching(path: str, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        folder = os.path.dirname(path)
        on_disk.append(sorted(os.listdir(folder)))
        upload(path, external_id, metadata, **kwargs)

    monkeypatch.setattr(client.files, "upload", watching)
    parts(client, export.item_rows([item("unmatchedWithCandidates", f"e{n}") for n in range(40)]))

    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert len(on_disk) == 20
    assert all(len(names) == 1 for names in on_disk)  # the file being uploaded: those before it are gone


def test_the_rows_wait_on_the_disk_compressed_until_their_workbook_is_built(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeClient()
    on_disk: list[int] = []
    build = export.write_workbook

    def watching(path: str, sheets: Any) -> None:
        folder = os.path.dirname(path)
        on_disk.append(sum(os.path.getsize(os.path.join(folder, name)) for name in os.listdir(folder)))
        build(path, sheets)

    monkeypatch.setattr(export, "write_workbook", watching)
    rows = export.item_rows(
        [item("unmatchedWithCandidates", f"equipment_{n:06d}", label=f"Pump {n}") for n in range(3000)]
    )
    parts(client, rows)
    as_text = sum(len(",".join(row)) + 2 for row in rows)

    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert on_disk[0] * 5 < as_text  # a fifth of the text at most; plain text would be all of it


def test_the_export_says_how_much_disk_it_had_and_how_much_it_used(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(export, "ROWS_PER_FILE", 100)
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", f"e{n}") for n in range(450)]))

    out = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    resources = out["resources"]
    assert resources["disk"]["totalMb"] > 0
    assert 0 < resources["disk"]["freeAtStartMb"] <= resources["disk"]["totalMb"]
    largest = max(len(content) for name, content in client.files.content.items() if name.endswith(".xlsx"))
    assert resources["peakFolderBytes"] >= largest  # sampled while the workbook is on the disk
    assert resources["peakMemoryMb"] > 1
    assert "memoryLimitMb" in resources


def test_the_peak_includes_the_moment_when_every_spool_is_on_the_disk_and_no_workbook_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def tiny_workbook(path: str, sheets: Any) -> None:
        for sheet in sheets:  # a workbook that is nothing next to the rows it was made from
            list(sheet.rows())
            if sheet.done is not None:
                sheet.done()
        with open(path, "wb") as handle:
            handle.write(b"x")

    monkeypatch.setattr(export, "write_workbook", tiny_workbook)
    client = FakeClient()
    ids = [f"{(n * 2654435761) % 2**32:08x}-{(n * 40503) % 2**16:04x}" for n in range(2000)]  # not much to compress
    parts(client, export.item_rows([item("unmatchedWithCandidates", xid, label=xid[::-1]) for xid in ids]))

    out = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert out["resources"]["peakFolderBytes"] > 1000  # the compressed rows of 2,000 items, not the 1 byte workbook


def test_the_export_says_how_long_each_step_took_and_how_much_it_uploaded(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", f"e{n}") for n in range(50)]))
    build, upload, download = export.write_workbook, client.files.upload, client.files.download_bytes

    def slow_build(path: str, sheets: Any) -> None:
        time.sleep(0.05)
        build(path, sheets)

    def slow_upload(path: str, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        time.sleep(0.03)
        upload(path, external_id, metadata, **kwargs)

    def slow_download(external_id: str) -> bytes:
        time.sleep(0.02)
        return download(external_id)

    monkeypatch.setattr(export, "write_workbook", slow_build)
    monkeypatch.setattr(client.files, "upload", slow_upload)
    monkeypatch.setattr(client.files, "download_bytes", slow_download)

    out = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT, FILES})  # type: ignore[arg-type]

    seconds = out["seconds"]
    assert set(seconds) == {"totals", "reading", "building", "uploading", "tidying", "download", "total"}
    assert seconds["building"] >= 0.1  # two dimensions, a workbook each
    assert seconds["uploading"] >= 0.06
    assert seconds["download"] >= 0.04  # the one part, read twice
    assert seconds["total"] >= seconds["building"] + seconds["uploading"]
    assert 0 <= seconds["reading"] < seconds["total"]  # what is left of the second pass without the two above
    assert out["uploadedBytes"] > 0


def test_nothing_is_exported_when_none_of_the_parts_exist_and_the_files_of_the_run_are_left_as_they_are() -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1", label="the real one")]))
    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]  # removes the parts
    before = dict(client.files.content)
    uploads = len(client.files.uploads)

    out = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert out["exported"] is False
    assert "parts" in out["reason"]
    assert out["missingPieces"] == [0]
    assert client.files.content == before  # the real files were not written over with empty ones
    assert len(client.files.uploads) == uploads


def test_the_parts_are_kept_when_asked_so_that_the_export_can_be_run_again() -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))

    first = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT}, keep_parts=True)  # type: ignore[arg-type]
    kept = [name for name in client.files.content if name.startswith(export.PART_PREFIX)]
    second = export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert first["exported"] is True
    assert kept == [export.part_external_id(RUN, 0)]
    assert second["exported"] is True  # it could be run again
    assert not [name for name in client.files.content if name.startswith(export.PART_PREFIX)]  # and then it tidies up


def test_an_export_of_a_run_again_leaves_no_file_of_the_earlier_export_that_the_new_one_does_not_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", f"e{n}") for n in range(3)]))
    monkeypatch.setattr(export, "ROWS_PER_FILE", 1)
    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT}, keep_parts=True)  # type: ignore[arg-type]
    assert files_of(client, EQUIPMENT, RUN) == [name_of(EQUIPMENT, number=n) for n in (1, 2, 3)]

    monkeypatch.setattr(export, "ROWS_PER_FILE", 100)
    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert files_of(client, EQUIPMENT, RUN) == [name_of(EQUIPMENT)]


def test_the_export_action_passes_keep_parts_on() -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))
    payload = {"runId": RUN, "shardCount": 1, "scope": "all", "keepParts": True}

    out = runner.export_workbook(client, CFG, payload)  # type: ignore[arg-type]

    assert out["exported"] is True
    assert [name for name in client.files.content if name.startswith(export.PART_PREFIX)]


def test_the_temporary_folder_is_removed_even_when_an_upload_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    client = FakeClient()
    folders: list[str] = []

    def failing(path: str, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        folders.append(os.path.dirname(path))
        raise OSError("no space left on device")

    monkeypatch.setattr(client.files, "upload", failing)
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))

    with pytest.raises(OSError, match="no space"):
        export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert folders
    assert not any(os.path.exists(folder) for folder in folders)


def test_nothing_is_left_on_the_disk_when_a_run_fails_part_way(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    system_temp = tmp_path / "temp"
    system_temp.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(system_temp))
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]), export.item_rows([]))
    download, calls = client.files.download_bytes, []

    def failing(external_id: str) -> bytes:
        calls.append(external_id)
        if len(calls) == 4:  # the first part of the second pass: rows are written, then the next part cannot be read
            raise OSError("connection lost")
        return download(external_id)

    monkeypatch.setattr(client.files, "download_bytes", failing)

    with pytest.raises(OSError, match="connection lost"):
        export.build_workbook(client, CFG, RUN, 2, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert list(system_temp.iterdir()) == []  # what the workbook writer spools is in the folder that is removed


def test_the_parts_are_removed_once_the_files_are_uploaded() -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))

    export.build_workbook(client, CFG, RUN, 1)  # type: ignore[arg-type]

    assert not [name for name in client.files.content if name.startswith(export.PART_PREFIX)]
    assert files_of(client, EQUIPMENT, RUN)


def test_a_part_that_never_arrived_is_named_in_the_summary_and_does_not_stop_the_export() -> None:
    client = FakeClient()
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))

    out = export.build_workbook(client, CFG, RUN, 3)  # type: ignore[arg-type]

    sheets = read_workbook(client.files.content[name_of(EQUIPMENT)])
    assert out["missingPieces"] == [1, 2]
    assert any("Incomplete" in cell for row in sheets["Summary"] for cell in row)
    assert client.files.meta[name_of(EQUIPMENT)]["missingPieces"] == "[1, 2]"


def test_files_older_than_the_retention_are_deleted_and_the_new_ones_are_kept() -> None:
    client = FakeClient()
    now = datetime.now(UTC)
    old_ones = ("cq-unlinked-run-old.xlsx", "cq-unlinked-dim-files-run-old.csv", f"cq-unlinked-files-{RUN2}-001.xlsx")
    for name, age in ((old_ones[0], 40), (old_ones[1], 40), (old_ones[2], 40), ("cq-unlinked-run-recent.xlsx", 5)):
        client.files.content[name], client.files.meta[name] = b"x", {}
        client.files.created[name] = int((now - timedelta(days=age)).timestamp() * 1000)
    parts(client, export.item_rows([item("unmatchedWithCandidates", "e1")]))

    out = export.build_workbook(client, CFG, RUN, 1, now, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert out["removed"] == 3
    kept = [name for name in client.files.content if not name.startswith(export.PART_PREFIX)]
    assert sorted(kept) == sorted(["cq-unlinked-run-recent.xlsx", name_of(EQUIPMENT)])


def test_nothing_is_exported_without_a_data_set() -> None:
    client = FakeClient()
    cfg = build_config({})

    assert export.data_set_id(client, cfg) is None  # type: ignore[arg-type]
    assert export.build_workbook(client, cfg, RUN, 1)["exported"] is False  # type: ignore[arg-type]
    assert client.files.uploads == []


def test_the_data_set_must_exist() -> None:
    assert export.data_set_id(FakeClient(with_data_set=False), CFG) is None  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [3, None, ["x"]])
def test_the_data_set_setting_must_be_text(bad: Any) -> None:
    with pytest.raises(ValueError, match="exportDataSet"):
        build_config({"exportDataSet": bad})


# ---------------------------------------------------------------- a run for some dimensions only


def first_run_then(client: FakeClient, rows: list[tuple[str, ...]], measured: set[str]) -> dict[str, Any]:
    """The first run measured everything (an equipment and a file item); then a run measured only `measured`."""
    export.write_part(
        client,  # type: ignore[arg-type]
        77,
        RUN,
        0,
        [
            *export.item_rows([item("unmatchedWithCandidates", "e1", label="old equipment")]),
            *export.item_rows([item("unlinkedByCategory", "f1", dim="files")]),
        ],
    )
    export.build_workbook(client, CFG, RUN, 1)  # type: ignore[arg-type]
    export.write_part(client, 77, RUN2, 0, rows)  # type: ignore[arg-type]
    return export.build_workbook(client, CFG, RUN2, 1, measured=measured)  # type: ignore[arg-type]


def test_a_run_for_one_dimension_replaces_the_files_of_that_dimension_and_leaves_the_others() -> None:
    client = FakeClient()

    out = first_run_then(client, export.item_rows([item("unmatchedWithCandidates", "e9")]), {EQUIPMENT})

    assert files_of(client, EQUIPMENT) == [name_of(EQUIPMENT, RUN2)]  # replaced, not added to
    assert [
        row[1] for row in read_workbook(client.files.content[name_of(EQUIPMENT, RUN2)])["Equipment without asset"]
    ] == [
        "External ID",
        "e9",
    ]
    assert files_of(client, FILES) == [name_of(FILES, RUN)]  # not measured, so as the first run left it
    assert out["measured"] == [EQUIPMENT]
    assert out["files"] == 1


def test_a_dimension_that_now_has_nothing_to_list_replaces_what_it_listed_before() -> None:
    client = FakeClient()

    first_run_then(client, [], {EQUIPMENT})  # the second run's part holds no row at all

    assert files_of(client, EQUIPMENT) == [name_of(EQUIPMENT, RUN2)]
    assert "Equipment without asset" not in read_workbook(client.files.content[name_of(EQUIPMENT, RUN2)])


def test_the_files_of_a_dimension_a_failed_export_replaces_are_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(export, "ROWS_PER_FILE", 1)
    client = FakeClient()
    export.write_part(client, 77, RUN, 0, export.item_rows([item("unmatchedWithCandidates", "e1")]))  # type: ignore[arg-type]
    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]
    upload = client.files.upload
    uploaded: list[str] = []

    def failing_second(path: str, external_id: str, metadata: dict[str, str], **kwargs: Any) -> None:
        if uploaded:
            raise OSError("no space left on device")
        uploaded.append(external_id)
        upload(path, external_id, metadata, **kwargs)

    monkeypatch.setattr(client.files, "upload", failing_second)
    export.write_part(
        client,  # type: ignore[arg-type]
        77,
        RUN2,
        0,
        export.item_rows([item("unmatchedWithCandidates", "e8"), item("unmatchedWithCandidates", "e9")]),
    )

    with pytest.raises(OSError):
        export.build_workbook(client, CFG, RUN2, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert name_of(EQUIPMENT, RUN) in client.files.content  # the older, complete set is still there
    assert client.files.meta[name_of(EQUIPMENT, RUN)]["last"] == "true"
    assert client.files.meta[name_of(EQUIPMENT, RUN2)].get("last") is None  # the new set never got its last file


def test_the_rows_a_run_did_not_measure_are_dropped_from_its_parts() -> None:
    client = FakeClient()
    export.write_part(
        client,  # type: ignore[arg-type]
        77,
        RUN,
        0,
        [
            *export.item_rows([item("unmatchedWithCandidates", "e1")]),
            *export.item_rows([item("unlinkedByCategory", "f1", dim="files")]),
        ],
    )

    export.build_workbook(client, CFG, RUN, 1, measured={EQUIPMENT})  # type: ignore[arg-type]

    assert files_of(client, FILES) == []
    sheets = read_workbook(client.files.content[name_of(EQUIPMENT)])
    assert [row[1] for row in sheets["Equipment without asset"]] == ["External ID", "e1"]


def test_every_list_belongs_to_the_dimension_that_measures_it() -> None:
    assert set(export.SHEET_DIMENSION.values()) <= set(export.DIMENSION_ORDER)
    assert len(export.SHEET_DIMENSION) == len(export.SHEETS)
    assert export.row_dimension((export.SUMMARY, "files", "m", "", "1", "1", "0")) == "files"
    assert (
        export.row_dimension(
            export.item_rows([], [{"view": "V", "property": "p", "label": "l", "external_id": "x", "space": "s"}])[0]
        )
        == "configured"
    )
