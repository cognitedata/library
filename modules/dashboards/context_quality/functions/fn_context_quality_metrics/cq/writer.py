"""Builds record rows and appends them to the immutable stream (Records API)."""

import hashlib
import json
import uuid
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from cognite.client import CogniteClient

from cq.breakdowns import Bucket
from cq.extra_links import LinkGap
from cq.types import DrillItem, Row, RowProps, RunConfig

NO_DIM = "unknown"
_KEY_SEPARATOR = "|"
# A record's external id is `<run id>:<key>` plus a `|p<piece>` suffix when a space is split, within the 256 characters
# the Records API allows. The readable form of a key stays well below that.
_MAX_READABLE_KEY_LENGTH = 160


def now_iso(ts: datetime | None = None) -> str:
    return (ts or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def new_run_id(ts: datetime | None = None) -> str:
    return (ts or datetime.now(UTC)).strftime("run-%Y%m%dT%H%M%S-") + uuid.uuid4().hex[:6]


def _digest(*logical_key: Any) -> str:
    """A stable 128-bit identifier of a complete logical key.

    The key is encoded as JSON, so no value can be mistaken for a separator, and hashed so that the record's external
    id stays short however long the entity id is. The same logical key always gives the same digest.
    """
    encoded = json.dumps(logical_key, separators=(",", ":"), ensure_ascii=True, default=str)
    return hashlib.sha256(encoded.encode("ascii")).hexdigest()[:32]


def _readable_key(prefix: str, *parts: Any) -> str:
    """A readable id from the parts of a logical key, or its digest when the readable form would not be safe.

    The parts are joined with `|`. A part that holds a `|` could make two keys read the same, and a long part could take
    the id past the length a record's external id allows, so such a key gets the digest of its parts instead.
    """
    texts = [str(part) for part in parts]
    readable = _KEY_SEPARATOR.join(texts)
    if any(_KEY_SEPARATOR in text for text in texts) or len(readable) > _MAX_READABLE_KEY_LENGTH:
        return f"{prefix}:{_digest(prefix, *parts)}"
    return f"{prefix}:{readable}"


def _clean(props: RowProps) -> RowProps:
    return {k: v for k, v in props.items() if v is not None}


def run_row(
    run_id: str,
    run_ts: datetime,
    status: str,
    scope: str = "all",
    warnings: str | None = None,
    rows_written: int | None = None,
) -> tuple[str, str, RowProps]:
    return (
        "run",
        status,
        _clean({"rowKind": "run", "status": status, "scope": scope, "warnings": warnings, "rowsWritten": rows_written}),
    )


def run_part_row(
    shard: int | None, detail: str, warnings: str | None, rows_written: int, cells_json: str | None = None
) -> tuple[str, RowProps]:
    """What one piece of a run reports to `finalize`: `shard` is its number, or None for the plan's own record.

    `detail` is `shard` for whole spaces, `batch` for a slice of one space and `plan` for the plan; `rowsWritten`
    counts the piece's rows, not this record. `cells_json` is for what a piece says besides: the plan's check of the
    rules (cq.rule_store)."""
    return (
        "part:plan" if shard is None else f"part:{shard:04d}",
        _clean(
            {
                "rowKind": "runPart",
                "entityId": "plan" if shard is None else f"shard-{shard}",
                "detail": detail,
                "warnings": warnings,
                "rowsWritten": rows_written,
                "cellsJson": cells_json,
            }
        ),
    )


@dataclass(frozen=True)
class ExclusionRuleRecord:
    """What a run says about one exclusion rule: the rule as it was written, and whether it was applied.

    `position` is the rule's place among all the rules of the run, in order. It is the key of the row, because a
    label is not unique: a skipped rule and one that applies can share it. `definition` is the rule as written, and
    `code` and `reason` say why a skipped rule was skipped.
    """

    position: int
    status: Literal["applied", "skipped"]
    definition: Mapping[str, object]
    code: str | None = None
    reason: str | None = None
    kind: str | None = (
        None  # the kind of entity an applied rule is for, as its views resolve (a view of the file may be one)
    )
    source: str | None = None  # where the rule came from: "deployment" or "file"


# A rule is a few levels deep at most. A definition deeper than this, or one that contains itself, is cut with "...".
_MAX_DEFINITION_DEPTH = 50


def _text_keys(value: object, path: frozenset[int] = frozenset(), depth: int = 0) -> object:
    """The value with every key of every mapping in it written as text, so that it can be sorted and dumped as JSON
    whatever the keys were (a rule from a YAML file can have a number or a date as a key). `path` holds the containers
    being copied, so that one that contains itself is cut instead of followed for ever."""
    if not isinstance(value, Mapping | list | tuple):
        return value
    if id(value) in path or depth >= _MAX_DEFINITION_DEPTH:
        return "..."
    inside = path | {id(value)}
    if isinstance(value, Mapping):
        return {str(key): _text_keys(item, inside, depth + 1) for key, item in value.items()}
    return [_text_keys(item, inside, depth + 1) for item in value]


def exclusion_rule_rows(records: Sequence[ExclusionRuleRecord]) -> list[Row]:
    """One row per exclusion rule of a run, applied or skipped. `exclusionCategory` is `rule:<label>`, the category of
    the run's exclusion rows for that rule, and `ruleDefinition` holds the rule, its status, where it came from (the
    deployment or the config file) and, if skipped, why. A row
    has no count: the counts are those of the exclusion rows. The key is the position, because two rules can share a
    label (a skipped one and one that applies)."""
    rows: list[Row] = []
    for record in records:
        label = record.definition.get("label")
        definition = {
            "rule": _text_keys(record.definition),
            "status": record.status,
            "code": record.code,
            "reason": record.reason,
            "kind": record.kind,
            "source": record.source,
        }
        rows.append(
            (
                f"rule:{record.position:04d}",
                _clean(
                    {
                        "rowKind": "exclusionRule",
                        "exclusionCategory": f"rule:{label.strip()}"
                        if isinstance(label, str) and label.strip()
                        else None,
                        "ruleDefinition": json.dumps(
                            {key: value for key, value in definition.items() if value is not None},
                            sort_keys=True,
                            separators=(",", ":"),
                            default=str,
                        ),
                    }
                ),
            )
        )
    return rows


def location_rows(locations: list[dict[str, Any]]) -> list[Row]:
    """One row per location that can be used as a scope: `entityId` is its external id, `entityLabel` its name, `detail`
    the external id of its parent, and `cellsJson` the instance spaces and facility ids it covers."""
    return [
        (
            f"loc:{_digest('location', location['id'])}",
            _clean(
                {
                    "rowKind": "location",
                    "entityId": location["id"],
                    "entityLabel": location["name"],
                    "detail": location["parent"],
                    "cellsJson": json.dumps(
                        {"spaces": location["spaces"], "facilityIds": location["facilityIds"]}, sort_keys=True
                    ),
                }
            ),
        )
        for location in locations
    ]


def aggregate_rows(agg: dict[tuple, list[Any]]) -> list[Row]:
    out: list[Row] = []
    for (metric, dim, unit, facility, div, disc, owner, tier, sub), (elig, passing, issue, vsum) in agg.items():
        out.append(
            (
                _readable_key("agg", metric, unit, div, disc, owner, tier, sub),
                _clean(
                    {
                        "rowKind": "aggregate",
                        "metricId": metric,
                        "dimensionId": dim,
                        "reportingUnitId": unit,
                        "facilityId": facility,
                        "divisionId": div,
                        "disciplineId": disc,
                        "ownerId": owner,
                        "tier": tier,
                        "subKey": sub,
                        "eligibleCount": elig,
                        "passingCount": passing,
                        "issueCount": issue,
                        "valueSum": round(vsum, 4) if vsum else None,
                        "notApplicable": True if elig == 0 else None,
                    }
                ),
            )
        )
    return out


def exclusion_rows(excl: dict[tuple, int]) -> list[Row]:
    out: list[Row] = []
    for (dim, cat, unit, facility, div, disc), count in excl.items():
        out.append(
            (
                _readable_key("excl", dim, cat, unit, div, disc),
                _clean(
                    {
                        "rowKind": "exclusion",
                        "dimensionId": dim,
                        "exclusionCategory": cat,
                        "reportingUnitId": unit,
                        "facilityId": facility,
                        "divisionId": div,
                        "disciplineId": disc,
                        "excludedCount": count,
                    }
                ),
            )
        )
    return out


def classification_rows(classifications: dict[tuple, list[int]]) -> list[Row]:
    out: list[Row] = []
    for (kind, cid, name, dim, unit, facility, div, disc, owner, tier), (elig, passing) in classifications.items():
        logical_key = ("classification", kind, cid, name, dim, unit, facility, div, disc, owner, tier)
        out.append(
            (
                f"cls:{kind}:{_digest(*logical_key)}",
                _clean(
                    {
                        "rowKind": "classification",
                        "classificationKind": kind,
                        "classificationId": cid,
                        "classificationName": name,
                        "dimensionId": dim,
                        "reportingUnitId": unit,
                        "facilityId": facility,
                        "divisionId": div,
                        "disciplineId": disc,
                        "ownerId": owner,
                        "tier": tier,
                        "eligibleCount": elig,
                        "passingCount": passing,
                        "issueCount": elig - passing,
                    }
                ),
            )
        )
    return out


def drilldown_rows(drill: list[DrillItem], cap: int) -> list[Row]:
    out: list[Row] = []
    per: dict[tuple, int] = {}
    for d in drill:
        g = d["g"]
        k = (d["metric"], g["unit"])
        per[k] = per.get(k, 0) + 1
        if per[k] > cap:
            continue
        out.append(
            (
                f"drill:{d['metric']}:{_digest('drilldown', d['metric'], d['dim'], g['unit'], d['id'])}",
                _clean(
                    {
                        "rowKind": "drilldown",
                        "metricId": d["metric"],
                        "dimensionId": d["dim"],
                        "reportingUnitId": g["unit"],
                        "facilityId": g["facility"],
                        "divisionId": g["div"],
                        "disciplineId": g["disc"],
                        "ownerId": d["owner"],
                        "tier": g["tier"],
                        "entityId": d["id"],
                        "entityLabel": d["label"],
                        "detail": d["detail"],
                        "matched": False,
                        "cellsJson": json.dumps(d["classes"], sort_keys=True) if d.get("classes") else None,
                    }
                ),
            )
        )
    return out


def extra_link_rows(counts: dict[tuple[str, str, str, str], list[int]], facility_spaces: dict[str, str]) -> list[Row]:
    """One row per (model, view, property, facility). dimensionId names the model and view, metricId the property."""
    out: list[Row] = []
    for (model, view, prop, space), (elig, passing, issue) in counts.items():
        out.append(
            (
                f"xlink:{_digest('extraLink', model, view, prop, space)}",
                _clean(
                    {
                        "rowKind": "extraLink",
                        "metricId": prop,
                        "dimensionId": f"{model}/{view}",
                        "reportingUnitId": space,
                        "facilityId": facility_spaces.get(space),
                        "eligibleCount": elig,
                        "passingCount": passing,
                        "issueCount": issue,
                        "notApplicable": True if elig == 0 else None,
                    }
                ),
            )
        )
    return out


def breakdown_rows(
    counts: dict[tuple[str, str, str, str, str], list[Bucket]], facility_spaces: dict[str, str]
) -> list[Row]:
    """One row per bucket of a breakdown. metricId is the link's property, subKey the property split by, entityId the
    identity of the bucket (a real value and a synthetic bucket never share one), entityLabel what it is called and, for
    a text value, valueSum how many text buckets the reader keeps (`top`)."""
    out: list[Row] = []
    for (model, view, prop, by, space), buckets in counts.items():
        for bucket in buckets:
            elig, passing, issue = bucket["counts"]
            out.append(
                (
                    f"xbrk:{_digest('linkBreakdown', model, view, prop, by, space, bucket['id'])}",
                    _clean(
                        {
                            "rowKind": "linkBreakdown",
                            "metricId": prop,
                            "dimensionId": f"{model}/{view}",
                            "subKey": by,
                            "entityId": bucket["id"],
                            "entityLabel": bucket["label"],
                            "valueSum": bucket["top"],
                            "reportingUnitId": space,
                            "facilityId": facility_spaces.get(space),
                            "eligibleCount": elig,
                            "passingCount": passing,
                            "issueCount": issue,
                        }
                    ),
                )
            )
    return out


def extra_link_gap_rows(gaps: list[LinkGap], facility_spaces: dict[str, str], cap: int) -> list[Row]:
    """One row per instance whose link is not set, cut at `cap` per (model, view, property, facility)."""
    out: list[Row] = []
    per: dict[tuple[str, str, str, str], int] = defaultdict(int)
    for gap in gaps:
        link = (gap["model"], gap["view"], gap["property"], gap["space"])
        per[link] += 1
        if per[link] > cap:
            continue
        out.append(
            (
                f"xgap:{_digest('extraLinkGap', *link, gap['external_id'])}",
                _clean(
                    {
                        "rowKind": "extraLinkGap",
                        "metricId": gap["property"],
                        "dimensionId": f"{gap['model']}/{gap['view']}",
                        "reportingUnitId": gap["space"],
                        "facilityId": facility_spaces.get(gap["space"]),
                        "entityId": gap["external_id"],
                        "entityLabel": gap["label"],
                        "detail": "link not set",
                    }
                ),
            )
        )
    return out


def ingest(
    client: CogniteClient, cfg: RunConfig, container_key: str, run_id: str, run_ts: datetime, rows: list[Row]
) -> int:
    """rows: [(rowKey, props)]. Adds runId/runTimestamp, writes in batches. Returns rows written."""
    project = client.config.project
    url = f"/api/v1/projects/{project}/streams/{cfg['stream']}/records"
    container = cfg[container_key]
    ts = now_iso(run_ts)
    written = 0
    for i in range(0, len(rows), cfg["batchSize"]):
        items = []
        for key, props in rows[i : i + cfg["batchSize"]]:
            p = dict(props, runId=run_id, runTimestamp=ts)
            items.append(
                {
                    "space": cfg["instanceSpace"],
                    "externalId": f"{run_id}:{key}",
                    "sources": [
                        {
                            "source": {"type": "container", "space": cfg["schemaSpace"], "externalId": container},
                            "properties": p,
                        }
                    ],
                }
            )
        client.post(url, json={"items": items})
        written += len(items)
    return written
