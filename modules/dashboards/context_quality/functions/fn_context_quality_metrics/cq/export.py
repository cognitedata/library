"""The Excel files of every unlinked (or incomplete) item of a run: files for each dimension, a sheet for each list.

The drill-down rows in the stream are capped, so the dashboard can only show a preview. The files hold the full lists:

1. Each piece of a run (a shard or a batch, cq.runner) writes its items as a small CSV part to Cognite Files while it
   runs. The part names the sheets its rows belong to, and how many.
2. After the run is complete, the `export` step reads the parts one at a time and writes the rows of each dimension
   into workbooks in streaming mode, `cq-unlinked-{dimension}-{runId}-{number}.xlsx`. A workbook holds at most
   `ROWS_PER_FILE` rows: when it is full it is uploaded and taken off the disk, and the next one is started. What the
   export holds on disk is therefore one workbook for each dimension, however many rows there are. The first workbook
   of a dimension has its `Summary` sheet, and the last one has `last: true` in its metadata, which is how a reader
   knows that the set is complete.
3. A run can be for some dimensions only (cq.scope). It writes the files of those dimensions and replaces the files of
   the same dimensions from earlier runs, once all of its own have been uploaded; the other dimensions keep the files
   of the run that last measured them.
4. The parts are removed, and so are the files of runs older than `exportRetentionDays`.

The files are a side product: a failure here never fails the run, and the run's numbers do not depend on them.
"""

import csv
import io
import json
import os
import shutil
import tempfile
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

import xlsxwriter
from cognite.client import CogniteClient

from cq.scope import CONFIGURED
from cq.types import DrillItem, RunConfig

WORKBOOK_PREFIX = "cq-unlinked-"
PART_PREFIX = "cq-unlinked-part-"
# The most list rows one workbook holds, over all of its sheets. It is what bounds the disk use of the export: a workbook
# in streaming mode takes about half a kilobyte of disk for each row until it is finished. It is also well below the
# 1,048,575 rows an Excel sheet can hold.
ROWS_PER_FILE = 50_000
ITEM, SUMMARY = "item", "summary"

COLUMNS = ("Name", "External ID", "Space", "Facility", "Details", "Owner", "Tier", "Classification")
# a part is a CSV of (kind, sheet, then these): the same columns for an item and for a summary line
PART_HEADER = ("kind", "sheet", "a", "b", "c", "d", "e", "f", "g", "h")

# The lists, in the order of the dimensions: drill-down metric -> (sheet title, what a row is). Titles are at most 31
# characters, the limit of an Excel sheet name.
SHEETS: dict[str, tuple[str, str]] = {
    "orphansByTier": ("Orphan assets", "asset with no parent and no children"),
    "depthOutliers": ("Assets too deep", "asset deeper than the depth limit"),
    "typeCoverageGaps": ("Assets without type", "asset with no asset type"),
    "activeChildrenUnderRetiredParents": ("Active under retired", "active asset under a retired parent"),
    "unmatchedWithCandidates": ("Equipment without asset", "equipment not linked to an asset"),
    "equipmentMissingSerial": ("Equipment no serial number", "equipment without a serial number"),
    "equipmentMissingManufacturer": ("Equipment no manufacturer", "equipment without a manufacturer"),
    "orphansByPrefix": ("Time series without asset", "time series not linked to an asset"),
    "staleTimeSeries": ("Stale time series", "time series with no recent datapoint"),
    "tier1CoverageGaps": ("Assets without time series", "asset no time series is linked to"),
    "unlinkedMaintenance": ("Maintenance without asset", "work order or notification without an asset"),
    "incompleteWorkOrders": ("Work orders not completed", "work order that is not completed"),
    "woWithoutNotification": ("Work orders no notification", "work order no notification is linked to"),
    "notificationsWithoutWorkOrder": ("Notifications no work order", "notification without a work order"),
    "unlinkedByCategory": ("Files without asset", "file not linked to an asset"),
    "filesMissingCategory": ("Files no category", "file without a category"),
    "filesMissingDescription": ("Files no description", "file without a description"),
    "filesMissingSourceId": ("Files no source ID", "file without a source ID"),
    "unlinked3dObjects": ("3D objects without asset", "3D object no asset is linked to"),
    "bboxGaps": ("3D no bounding box", "3D object without a full bounding box"),
    "unlinkedTier1": ("Assets without 3D object", "asset not linked to a 3D object"),
    "lowConfidenceQueue": ("Low confidence annotations", "annotation below the confidence threshold"),
    "pendingReview": ("Annotations pending review", "annotation still waiting for review"),
    "unapprovedAnnotations": ("Unapproved annotations", "annotation that is not approved"),
}

# the numbers of the metric cards, for the summary sheet: (dimension, metric, field) -> label
METRIC_LABELS: dict[str, str] = {
    "hierarchyCompletionRate": "Assets with a parent",
    "orphanRate": "Assets that are not orphans",
    "associationRate": "Equipment linked to an asset",
    "serialMfrCompleteness": "Equipment completeness",
    "tsToAssetRate": "Time series linked to an asset",
    "freshness": "Time series with recent data",
    "monitoringCoverage": "Assets with a time series",
    "woToAssetRate": "Work orders linked to an asset",
    "woToNotificationRate": "Work orders with a notification",
    "woCompletionRate": "Work orders completed",
    "notificationToAssetRate": "Notifications linked to an asset",
    "notificationToWoRate": "Notifications with a work order",
    "fileToAssetRate": "Files linked to an asset",
    "metadataCompleteness": "File metadata completeness",
    "threeDToAssetRate": "3D objects linked to an asset",
    "bboxCompleteness": "3D objects with a bounding box",
    "asset3dCoverage": "Assets with a 3D object",
    "annotationCount": "Annotations",
    "confidenceAverage": "Annotations with a confidence",
    "approvalMix": "Annotations by status",
    "lowConfidenceQueue": "Annotations not low confidence",
    "pendingReview": "Annotations reviewed",
}
DIMENSION_ORDER = (
    "asset-hierarchy",
    "equipment-asset",
    "time-series",
    "maintenance",
    "files",
    "model-3d",
    "file-annotation",
)
DIMENSION_NAMES = {
    "asset-hierarchy": "Asset hierarchy",
    "equipment-asset": "Equipment-Asset",
    "time-series": "Time series",
    "maintenance": "Maintenance workflow",
    "files": "Files",
    "model-3d": "3D model",
    "file-annotation": "File annotation",
}
_BAD_SHEET_CHARS = str.maketrans(dict.fromkeys("[]:*?/\\", "_"))

# The dimension each list belongs to (the sheets of configured links belong to CONFIGURED).
_LIST_DIMENSION = {
    "orphansByTier": "asset-hierarchy",
    "depthOutliers": "asset-hierarchy",
    "typeCoverageGaps": "asset-hierarchy",
    "activeChildrenUnderRetiredParents": "asset-hierarchy",
    "unmatchedWithCandidates": "equipment-asset",
    "equipmentMissingSerial": "equipment-asset",
    "equipmentMissingManufacturer": "equipment-asset",
    "orphansByPrefix": "time-series",
    "staleTimeSeries": "time-series",
    "tier1CoverageGaps": "time-series",
    "unlinkedMaintenance": "maintenance",
    "incompleteWorkOrders": "maintenance",
    "woWithoutNotification": "maintenance",
    "notificationsWithoutWorkOrder": "maintenance",
    "unlinkedByCategory": "files",
    "filesMissingCategory": "files",
    "filesMissingDescription": "files",
    "filesMissingSourceId": "files",
    "unlinked3dObjects": "model-3d",
    "bboxGaps": "model-3d",
    "unlinkedTier1": "model-3d",
    "lowConfidenceQueue": "file-annotation",
    "pendingReview": "file-annotation",
    "unapprovedAnnotations": "file-annotation",
}
SHEET_DIMENSION = {SHEETS[metric][0]: dimension for metric, dimension in _LIST_DIMENSION.items()}


def row_dimension(row: Iterable[str]) -> str:
    """The dimension a row of a part belongs to: a summary line names it, a list item has it by its sheet."""
    kind, second, *_ = row
    return second if kind == SUMMARY else SHEET_DIMENSION.get(second, CONFIGURED)


def part_external_id(run_id: str, piece: int) -> str:
    return f"{PART_PREFIX}{run_id}-{piece:04d}.csv"


def file_external_id(dimension: str, run_id: str, number: int) -> str:
    return f"{WORKBOOK_PREFIX}{dimension}-{run_id}-{number:03d}.xlsx"


def link_sheet(view: str, prop: str) -> str:
    """The sheet of a configured link: `View.property`, as a valid Excel sheet name."""
    return f"{view}.{prop}".translate(_BAD_SHEET_CHARS)[:31]


def _tier(value: Any) -> str:
    return "" if value is None else str(value)


def _classification(classes: dict[str, str] | None) -> str:
    return "; ".join(f"{kind}: {label}" for kind, label in sorted((classes or {}).items()))


def item_rows(drill: Iterable[DrillItem], links: Iterable[dict[str, Any]] = ()) -> list[tuple[str, ...]]:
    """The part's rows for the drill-down items and the configured-link gaps: (kind, sheet, the eight columns)."""
    rows: list[tuple[str, ...]] = []
    for item in drill:
        sheet = SHEETS.get(item["metric"])
        if sheet is None:
            continue
        g = item["g"]
        rows.append(
            (
                ITEM,
                sheet[0],
                item["label"] or "",
                item["id"],
                g["unit"],
                g["facility"] or "",
                item["detail"],
                item["owner"] or "",
                _tier(g["tier"]),
                _classification(item.get("classes")),
            )
        )
    for gap in links:
        rows.append(
            (
                ITEM,
                link_sheet(gap["view"], gap["property"]),
                gap["label"],
                gap["external_id"],
                gap["space"],
                "",
                "link not set",
                "",
                "",
                "",
            )
        )
    return rows


def summary_rows(agg: dict[tuple, list[Any]]) -> list[tuple[str, ...]]:
    """One line per (dimension, metric, field): how many were eligible, passed and did not, summed over the piece."""
    totals: dict[tuple[str, str, str], list[int]] = defaultdict(lambda: [0, 0, 0])
    for key, values in agg.items():
        metric, dim, sub = key[0], key[1], key[8]
        entry = totals[(dim, metric, sub or "")]
        entry[0] += values[0]
        entry[1] += values[1]
        entry[2] += values[2]
    return [
        (SUMMARY, dim, metric, sub, str(e), str(p), str(i), "", "", "")
        for (dim, metric, sub), (e, p, i) in totals.items()
    ]


def _sheet_counts(rows: list[tuple[str, ...]]) -> dict[str, int]:
    counts: dict[str, int] = defaultdict(int)
    for row in rows:
        if row[0] == ITEM:
            counts[row[1]] += 1
    return dict(counts)


def write_part(client: CogniteClient, data_set_id: int, run_id: str, piece: int, rows: list[tuple[str, ...]]) -> int:
    """Uploads the rows of one piece of the run as a CSV. -> rows uploaded. The sheet counts go in the file's
    metadata."""
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(PART_HEADER)
    writer.writerows(rows)
    client.files.upload_bytes(
        content=buffer.getvalue().encode("utf-8"),
        name=part_external_id(run_id, piece),
        external_id=part_external_id(run_id, piece),
        mime_type="text/csv",
        data_set_id=data_set_id,
        overwrite=True,
        metadata={"runId": run_id, "piece": str(piece), "sheets": json.dumps(_sheet_counts(rows))},
    )
    return len(rows)


def data_set_id(client: CogniteClient, cfg: RunConfig) -> int | None:
    """The id of the data set the files go to, or None when exporting is switched off (no `exportDataSet`)."""
    if not cfg["exportDataSet"]:
        return None
    found = client.data_sets.retrieve(external_id=cfg["exportDataSet"])
    return None if found is None else found.id


def _sheet_order(counts: dict[str, int]) -> list[str]:
    known = [title for title, _ in SHEETS.values() if title in counts]
    return known + sorted(sheet for sheet in counts if sheet not in known)


def _read_part(client: CogniteClient, external_id: str) -> Iterator[list[str]]:
    """The rows of a part, one at a time, without the header."""
    content = client.files.download_bytes(external_id=external_id).decode("utf-8")
    reader = csv.reader(io.StringIO(content))
    next(reader, None)
    yield from reader


class _DimensionFiles:
    """The workbooks of one dimension of a run, written as the rows arrive.

    A workbook that holds `ROWS_PER_FILE` rows is closed, uploaded and removed from the disk before the next is started,
    so the disk holds one workbook of the dimension at a time. A sheet is added to a workbook when its first row
    arrives. `summary` writes the first workbook's `Summary` sheet.
    """

    def __init__(
        self,
        client: CogniteClient,
        dataset: int,
        folder: str,
        dimension: str,
        run_id: str,
        summary: Callable[[Any, Any], None],
        missing: list[int],
    ) -> None:
        self._client, self._dataset, self._folder = client, dataset, folder
        self._dimension, self._run_id, self._summary, self._missing = dimension, run_id, summary, missing
        self.names: list[str] = []
        self.rows = 0
        self._in_file = 0
        self._start()

    def _start(self) -> None:
        name = file_external_id(self._dimension, self._run_id, len(self.names) + 1)
        self.names.append(name)
        self._path = os.path.join(self._folder, name)
        self._book = xlsxwriter.Workbook(self._path, {"constant_memory": True, "tmpdir": self._folder})
        self._header = self._book.add_format({"bold": True, "bg_color": "#E4E6E8", "bottom": 1})
        if len(self.names) == 1:
            self._summary(self._book.add_worksheet("Summary"), self._header)
        self._sheets: dict[str, Any] = {}
        self._next_row: dict[str, int] = {}
        self._in_file = 0

    def _new_sheet(self, title: str) -> Any:
        sheet = self._book.add_worksheet(title)
        sheet.write_row(0, 0, COLUMNS, self._header)
        sheet.freeze_panes(1, 0)
        sheet.set_column(0, 1, 34)
        sheet.set_column(2, 3, 26)
        sheet.set_column(4, 5, 36)
        sheet.set_column(6, 7, 16)
        self._sheets[title], self._next_row[title] = sheet, 1
        return sheet

    def add(self, title: str, row: Iterable[str]) -> None:
        if self._in_file >= ROWS_PER_FILE:
            self._finish(last=False)
            self._start()
        sheet = self._sheets.get(title) or self._new_sheet(title)
        sheet.write_row(self._next_row[title], 0, row)
        self._next_row[title] += 1
        self._in_file += 1
        self.rows += 1

    def close(self) -> None:
        """Finishes the last workbook, which says that the set is complete."""
        self._finish(last=True)

    def _finish(self, last: bool) -> None:
        for title, sheet in self._sheets.items():
            sheet.autofilter(0, 0, self._next_row[title] - 1, len(COLUMNS) - 1)
        self._book.close()
        name = self.names[-1]
        metadata = {
            "runId": self._run_id,
            "dimension": self._dimension,
            "file": str(len(self.names)),
            "sheets": json.dumps({title: rows - 1 for title, rows in self._next_row.items()}),
            "missingPieces": json.dumps(self._missing),
            **({"last": "true"} if last else {}),
        }
        self._client.files.upload(
            path=self._path,
            name=name,
            external_id=name,
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            data_set_id=self._dataset,
            overwrite=True,
            metadata=metadata,
        )
        os.remove(self._path)


def build_workbook(
    client: CogniteClient,
    cfg: RunConfig,
    run_id: str,
    pieces: int,
    now: datetime | None = None,
    measured: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Writes the files of a run from its parts, uploads them, and tidies up. -> what was done.

    `measured` names the dimensions the run measured (CONFIGURED for the configured links); every dimension when None.
    """
    with ExitStack() as cleanup:
        return _build_workbook(client, cfg, run_id, pieces, now, measured, cleanup)


def _build_workbook(
    client: CogniteClient,
    cfg: RunConfig,
    run_id: str,
    pieces: int,
    now: datetime | None,
    measured: Iterable[str] | None,
    cleanup: ExitStack,
) -> dict[str, Any]:
    """The work of `build_workbook`. What it creates on disk is removed by `cleanup`, whether it succeeds or fails."""
    dataset = data_set_id(client, cfg)
    if dataset is None:
        return {"exported": False, "reason": "exportDataSet is not set"}
    everything = (*DIMENSION_ORDER, CONFIGURED)
    this_run = frozenset(everything if measured is None else measured)
    wanted = [part_external_id(run_id, piece) for piece in range(pieces)]
    found = client.files.retrieve_multiple(external_ids=wanted, ignore_unknown_ids=True)
    present = {file.external_id: file for file in found}
    missing = [piece for piece, name in enumerate(wanted) if name not in present]
    counts: dict[str, int] = defaultdict(int)
    for file in present.values():
        for sheet, count in json.loads((file.metadata or {}).get("sheets", "{}")).items():
            if SHEET_DIMENSION.get(sheet, CONFIGURED) in this_run:  # a list of a dimension the run left out has no rows
                counts[sheet] += count
    # The numbers of the metric cards are small: they are read from the parts first, so that the first workbook of a
    # dimension can start with them. The lists are then read in a second pass and never held.
    totals: dict[tuple[str, str, str], list[int]] = defaultdict(lambda: [0, 0, 0])
    for name in wanted:
        if name not in present:
            continue
        for row in _read_part(client, name):
            if row[0] == SUMMARY and row[1] in this_run:
                entry = totals[(row[1], row[2], row[3])]
                for index in range(3):
                    entry[index] += int(row[4 + index])
    folder = tempfile.mkdtemp()
    cleanup.callback(shutil.rmtree, folder, ignore_errors=True)
    files = {
        dimension: _DimensionFiles(
            client,
            dataset,
            folder,
            dimension,
            run_id,
            partial(_write_summary, dimension=dimension, totals=totals, counts=counts, missing=missing, run_id=run_id),
            missing,
        )
        for dimension in everything
        if dimension in this_run
    }
    for name in wanted:
        if name not in present:
            continue
        for row in _read_part(client, name):
            if row[0] == ITEM and row_dimension(row) in this_run:
                files[row_dimension(row)].add(row[1], row[2:10])
    for dimension_files in files.values():
        dimension_files.close()
    if present:
        client.files.delete(external_id=list(present), ignore_unknown_ids=True)
    uploaded = {name for dimension_files in files.values() for name in dimension_files.names}
    replaced = [
        file.external_id
        for file in client.files.list(external_id_prefix=WORKBOOK_PREFIX, data_set_ids=[dataset], limit=-1)
        if file.external_id
        and (file.metadata or {}).get("dimension") in this_run
        and (file.metadata or {}).get("runId") != run_id
    ]
    if replaced:
        client.files.delete(external_id=replaced, ignore_unknown_ids=True)
    removed = remove_old_files(client, cfg, dataset, uploaded, now or datetime.now(UTC))
    return {
        "exported": True,
        "files": len(uploaded),
        "rows": sum(dimension_files.rows for dimension_files in files.values()),
        "missingPieces": missing,
        "measured": sorted(this_run),
        "removed": removed,
    }


def _write_summary(
    sheet: Any,
    header: Any,
    *,
    dimension: str,
    totals: dict[tuple[str, str, str], list[int]],
    counts: dict[str, int],
    missing: list[int],
    run_id: str,
) -> None:
    """The `Summary` sheet of a dimension: the numbers of its metric cards, and how many rows each of its lists has."""
    sheet.write_row(0, 0, ("Dimension", "Metric", "Field", "Eligible", "Passing", "Remaining", "Share passing"), header)
    sheet.set_column(0, 2, 30)
    sheet.set_column(3, 6, 14)
    row = 1
    for (dim, metric, sub), (eligible, passing, issue) in sorted(
        (item for item in totals.items() if item[0][0] == dimension), key=lambda item: item[0][1:]
    ):
        share = f"{round(100 * passing / eligible)}%" if eligible else ""
        sheet.write_row(
            row,
            0,
            (DIMENSION_NAMES.get(dim, dim), METRIC_LABELS.get(metric, metric), sub, eligible, passing, issue, share),
        )
        row += 1
    row += 1
    sheet.write_row(row, 0, ("List (sheet)", "Rows"), header)
    for title in _sheet_order(
        {title: rows for title, rows in counts.items() if SHEET_DIMENSION.get(title, CONFIGURED) == dimension}
    ):
        row += 1
        sheet.write_row(row, 0, (title, counts[title]))
    row += 2
    sheet.write(row, 0, f"Run {run_id}")
    if missing:
        sheet.write(
            row + 1, 0, f"Incomplete: the lists of {len(missing)} parts of the run could not be exported ({missing})."
        )


def remove_old_files(client: CogniteClient, cfg: RunConfig, dataset: int, keep: set[str], now: datetime) -> int:
    """Deletes the files of runs older than `exportRetentionDays`, except `keep` and the parts. -> how many.

    That is also what removes the single workbooks and the dimension files that earlier versions wrote."""
    cutoff = int((now - timedelta(days=cfg["exportRetentionDays"])).timestamp() * 1000)
    old = [
        file.external_id
        for file in client.files.list(external_id_prefix=WORKBOOK_PREFIX, data_set_ids=[dataset], limit=-1)
        if file.external_id
        and file.external_id not in keep
        and not file.external_id.startswith(PART_PREFIX)
        and (file.created_time or 0) < cutoff
    ]
    if old:
        client.files.delete(external_id=old, ignore_unknown_ids=True)
    return len(old)
