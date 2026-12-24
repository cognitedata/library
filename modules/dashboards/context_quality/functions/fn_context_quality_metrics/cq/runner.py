"""compute_metrics and validate actions."""

import json
import time
from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from cognite.client import CogniteClient
from cognite.client.data_classes.data_modeling import NodeId, ViewId
from cognite.client.exceptions import CogniteAPIError

from cq import export, locations, measure, resilience, writer
from cq.availability import encode_warnings, extra_link_truncation_warnings, no_source_warnings
from cq.batching import Leaf, batch_filter, split_leaves
from cq.breakdowns import Breakdown, break_down, parse_breakdowns
from cq.config import DEFAULT_CONFIG, require_resources
from cq.discovery import discover_facility_spaces
from cq.exclusion_rules import ParsedRules
from cq.extra_links import (
    ExtraLink,
    count_links,
    excluded_link_nodes,
    extra_facility_spaces,
    extra_facility_spaces_from_counts,
    find_gaps,
    link_exclusion_counts,
    parse_extra_links,
)
from cq.fanout import finish_tasks, merge_warnings, tasks_fit
from cq.lookups import fetch_cross
from cq.metrics import compute
from cq.planning import plan_work
from cq.reader import (
    KIND_VIEWS,
    count_extra_link_instances,
    count_kinds_by_space_remote,
    leaf_tools,
    load_all,
    load_batch,
    load_extra_links,
    load_shard,
    validate_extra_links,
)
from cq.resilience import patiently, phase, watched
from cq.rule_fields import needed_fields
from cq.rule_run import effective_rules, rule_records, rule_summary, rule_warnings
from cq.rule_store import RuleCheck, check_of, rules_for_piece, store_rules, verify_stored
from cq.run_rows import read_run_rows
from cq.scope import filter_result, parse_scope
from cq.types import EntityKey, LoadedData, Row, RowProps, RunConfig

# The plan is one function call, which has ten minutes. Cutting big kinds into slices stops after this long.
PLAN_SPLIT_SECONDS = 360


def _grain_needs_assets(cfg: RunConfig) -> bool:
    """Whether the grain of an entity comes from the asset it links to (only when tier or division is configured)."""
    return bool(cfg["tieringEnabled"] or cfg["divisionTagPrefix"])


def latest_datapoints(client: CogniteClient, data: LoadedData) -> dict[EntityKey, datetime | None]:
    ids = [NodeId(t["space"], t["id"]) for t in data["timeseries"]]
    out = {(i.space, i.external_id): None for i in ids}
    if ids:
        phase(f"reading the latest datapoint of {len(ids)} time series")
    retrieve = resilience.retrying(client.time_series.data.retrieve_latest)
    for i in range(0, len(ids), 500):
        res = retrieve(instance_id=ids[i : i + 500], ignore_unknown_ids=True)
        for r in res:
            ts = r.timestamp
            if isinstance(ts, (list, tuple)) or hasattr(ts, "__len__"):
                ts = ts[0] if len(ts) else None
            if isinstance(ts, (int, float)):
                ts = datetime.fromtimestamp(ts / 1000, tz=UTC)
            iid = r.instance_id
            if iid is not None and isinstance(ts, datetime):
                out[(iid.space, iid.external_id)] = ts.astimezone(UTC)
    phase("counting")
    return out


class MissingInputError(RuntimeError):
    """The inputs a run needs are not there. Raised before anything is written, so no run is started or completed."""


def compute_run(
    client: CogniteClient,
    cfg: RunConfig,
    rules: ParsedRules | None = None,
    fields: Mapping[str, frozenset[str]] | None = None,
) -> tuple[LoadedData, dict[str, Any]]:
    """Read every entity, and count. `rules` are the exclusion rules, and `fields` the properties they need."""
    data = load_all(client, cfg, fields)
    if not data["facility_spaces"]:
        raise MissingInputError(
            "No facility spaces were found: no instance space holds enough entities, or facilitySpaces is empty. "
            "Nothing was written, so the previous run stays current."
        )
    result = compute(data, cfg, latest_datapoints(client, data), rules=rules)
    return data, result


def _run_with(client: CogniteClient, cfg: RunConfig, rules: ParsedRules | None) -> tuple[LoadedData, dict[str, Any]]:
    """`compute_run` for the rules of a run. A run with no rules makes exactly the call it always made."""
    if rules is None:
        return compute_run(client, cfg)
    return compute_run(client, cfg, rules, needed_fields(rules))


def _split_by(specs: list[Breakdown]) -> dict[str, list[Breakdown]]:
    """The keyword for `load_extra_links`: a run without breakdowns makes exactly the call it always made."""
    return {"breakdowns": specs} if specs else {}


def extra_link_rows(
    client: CogniteClient,
    links: list[ExtraLink],
    data: LoadedData,
    cfg: RunConfig,
    rules: ParsedRules | None = None,
    breakdowns: list[Breakdown] | None = None,
) -> tuple[list[Row], list[dict[str, Any]]]:
    """The rows for the payload's extra links: the counts per facility, then the instances without the link.

    The nodes that exclusion rules remove are not counted and are not listed; they are counted as excluded, under the
    dimension `model/View`. Also returns the warnings for lists cut at the cap. A run without links reads no model.
    """
    if not links:
        return [], []
    fields = needed_fields(rules) if rules is not None else {}
    if any("/" in target for target in fields):  # a rule needs more of the file's views than their properties
        nodes = load_extra_links(client, links, fields=fields, **_split_by(breakdowns or []))
    else:
        nodes = load_extra_links(client, links, **_split_by(breakdowns or []))
    excluded = excluded_link_nodes(links, nodes, rules)
    facilities = extra_facility_spaces(nodes, data["facility_spaces"], cfg)
    gaps = find_gaps(links, nodes, facilities, excluded)
    rows = writer.extra_link_rows(count_links(links, nodes, facilities, None, excluded), facilities)
    rows += writer.extra_link_gap_rows(gaps, facilities, cfg["drilldownCap"])
    rows += writer.exclusion_rows(link_exclusion_counts(facilities, excluded))
    rows += writer.breakdown_rows(break_down(breakdowns or [], nodes, facilities, excluded), facilities)
    return rows, extra_link_truncation_warnings(gaps, cfg["drilldownCap"])


def build_rows(result: dict[str, Any], cfg: RunConfig) -> list[Row]:
    return (
        writer.aggregate_rows(result["agg"])
        + writer.exclusion_rows(result["exclusions"])
        + writer.drilldown_rows(result["drilldown"], cfg["drilldownCap"])
        + writer.classification_rows(result["classifications"])
    )


def compute_metrics(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    require_resources(cfg, writes=not payload.get("dry_run"))
    links = parse_extra_links(payload.get("extraLinks"))
    if parse_scope(payload.get("scope"), links_given=bool(links)).partial:
        raise ValueError("compute_metrics measures every dimension in one call. Use plan for a run of some of them.")
    breakdowns = parse_breakdowns(payload.get("extraLinks"))
    if links:  # a wrong name or boundary fails here, before the Core entities are read
        validate_extra_links(client, links, **_split_by(breakdowns))
    rules = effective_rules(client, cfg, payload)
    data, result = _run_with(client, cfg, rules)
    main_rows = build_rows(result, cfg)
    link_rows, link_warnings = extra_link_rows(client, links, data, cfg, rules, breakdowns)
    main_rows += link_rows
    found, location_warnings = locations.read(client, data["facility_spaces"])
    main_rows += writer.location_rows(found)
    warnings = [*result["warnings"], *link_warnings, *location_warnings]
    if rules is not None:
        main_rows += writer.exclusion_rule_rows(rule_records(rules))
        warnings += rule_warnings(rules)
    summary = {
        "status": "succeeded",
        "action": "compute_metrics",
        "facilities": data["facility_spaces"],
        "aggregateRows": sum(1 for k, _ in main_rows if k.startswith("agg")),
        "exclusionRows": sum(1 for k, _ in main_rows if k.startswith("excl")),
        "drilldownRows": sum(1 for k, _ in main_rows if k.startswith("drill")),
        "classificationRows": sum(1 for k, _ in main_rows if k.startswith("cls")),
        "extraLinkRows": sum(1 for k, _ in main_rows if k.startswith("xlink")),
        "extraLinkGapRows": sum(1 for k, _ in main_rows if k.startswith("xgap")),
        "locationRows": len(found),
        "notApplicableRows": sum(1 for k, p in main_rows if k.startswith("agg") and p.get("notApplicable") is True),
        "warnings": warnings,
    }
    if rules is not None:
        summary["exclusionRuleRows"] = len(rules.applied) + len(rules.skipped)
    if payload.get("dry_run"):
        summary["dryRun"] = True
        if payload.get("return_rows"):
            summary["rows"] = [
                dict(key=k, **p) for k, p in main_rows if k.startswith(("agg", "excl", "cls", "xlink", "xgap", "rule:"))
            ]
        return summary
    run_id, run_ts = writer.new_run_id(), datetime.now(UTC)
    writer.ingest(
        client,
        cfg,
        "relationshipContainer",
        run_id,
        run_ts,
        [("run:started", writer.run_row(run_id, run_ts, "started")[2])],
    )
    n = writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, main_rows)
    # the 'complete' marker is written last: a run is only readable once it exists
    writer.ingest(
        client,
        cfg,
        "relationshipContainer",
        run_id,
        run_ts,
        [
            (
                "run:complete",
                writer.run_row(run_id, run_ts, "complete", warnings=encode_warnings(warnings), rows_written=n)[2],
            )
        ],
    )
    summary.update(runId=run_id, rowsWritten=n)
    return summary


def _parse_iso(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def _rekey(rows: list[Row], piece: int) -> list[Row]:
    """Row keys that no other piece of the run can also produce: pieces count slices of the same space, and rows of the
    same grain would otherwise get the same key. A consumer sums rows, so two rows of one grain are fine."""
    return [(f"{key}|p{piece}", props) for key, props in rows]


def _facility_totals(by_kind: dict[str, dict[str, int]], spaces: dict[str, str]) -> dict[str, int]:
    return {kind: sum(counts.get(space, 0) for space in spaces) for kind, counts in by_kind.items()}


def plan(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Step one of a run in parallel pieces: finds the facilities without loading anything, starts the run, and returns
    the tasks that count it.

    The output is read by the workflow's dynamic task, which runs the returned tasks, and by `finalize`. Facilities are
    found with aggregate counts per space, the same rule `load_all` applies to what it reads. A space with no more than
    `shardTargetEntities` entities is counted whole (`compute_shard`; small spaces share a call). A bigger space is cut
    by kind and, for a kind that is still too big, by the start of the entities' ids (`compute_batch`, cq.planning).
    With `maxConcurrentShards`, only that many calls run at once.

    Payload: `functionExternalId` (the function the tasks call), and the same `config` and `extraLinks` as
    `compute_metrics`, which every task receives.
    """
    require_resources(cfg, writes=True)
    function_external_id = payload.get("functionExternalId")
    if not isinstance(function_external_id, str) or not function_external_id:
        raise ValueError("plan needs functionExternalId: the external id of this function, which runs the tasks")
    all_links = parse_extra_links(payload.get("extraLinks"))
    scope = parse_scope(payload.get("scope"), links_given=bool(all_links))
    links = all_links if scope.configured else []
    by_kind, unavailable = count_kinds_by_space_remote(client)
    # the facilities are found from every kind; only the kinds of the scope are cut into work
    scoped_by_kind = by_kind if scope.kinds is None else {kind: v for kind, v in by_kind.items() if kind in scope.kinds}
    totals: dict[str, int] = defaultdict(int)
    for counts in by_kind.values():
        for space, count in counts.items():
            totals[space] += count
    core = discover_facility_spaces(dict(totals), cfg)
    if not core:
        raise MissingInputError(
            "No facility spaces were found: no instance space holds enough entities, or facilitySpaces is empty. "
            "Nothing was written, so the previous run stays current."
        )
    plan_deadline = time.monotonic() + PLAN_SPLIT_SECONDS
    breakdowns = parse_breakdowns(payload.get("extraLinks")) if scope.configured else []
    view_ids = validate_extra_links(client, links, **_split_by(breakdowns)) if links else {}
    link_counts = count_extra_link_instances(client, view_ids)
    per_space: dict[str, int] = defaultdict(int)
    for by_space in link_counts.values():
        for space, count in by_space.items():
            per_space[space] += count
    facilities = extra_facility_spaces_from_counts(dict(per_space), core, cfg) if links else dict(core)
    link_counts = {key: {s: n for s, n in by_space.items() if s in facilities} for key, by_space in link_counts.items()}
    run_id, run_ts = writer.new_run_id(), datetime.now(UTC)
    common = {
        "runId": run_id,
        "runTimestamp": writer.now_iso(run_ts),
        "extraLinks": payload.get("extraLinks") if scope.configured else [],
        "config": _non_default(payload.get("config"), without=("exclusionRules",)),
        "scope": scope.to_payload(),
    }
    # The rules are decided with the links that the pieces will have, so that they decide the same. They are stored once
    # (below), not in the tasks: the plan's tasks must fit in what a task may output, and rules in the shared block would
    # be paid for once per shard. A task carries only a check, and only when some rule applies.
    rules = effective_rules(client, cfg, {**payload, "extraLinks": common["extraLinks"]})
    if rules is not None and rules.count:
        common["ruleCheck"] = check_of(rules).shared()

    def leaves_of(space: str, key: str) -> list[tuple[Leaf, int]]:
        """The slices of a big kind, or of a configured view, of one space."""
        if "|" in key:
            model, view = key.split("|", 1)
            view_id, edge, total = view_ids[(model, view)], False, link_counts[(model, view)][space]
        else:
            space_, xid, edge = KIND_VIEWS[key]
            view_id, total = ViewId(space_, xid, "v1"), by_kind[key][space]
        count_leaves, sample_id = leaf_tools(client, view_id, space, edge=edge)
        target = cfg["shardTargetEntities"]
        if key == "timeseries":
            target = min(target, cfg["shardTargetTimeSeries"])
        return split_leaves(total, target, count_leaves, sample_id, plan_deadline)

    def tasks_for(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return finish_tasks(items, function_external_id, common, cfg["maxConcurrentShards"])

    items = plan_work(
        core=core,
        facilities=facilities,
        kind_counts=scoped_by_kind,
        link_counts=link_counts,
        target=cfg["shardTargetEntities"],
        kind_targets={"timeseries": cfg["shardTargetTimeSeries"]},
        max_tasks=cfg["maxShards"],
        leaves_of=leaves_of,
        fits=lambda candidate: tasks_fit(tasks_for(candidate)),
    )
    tasks = tasks_for(items)
    split_deadline_reached = time.monotonic() > plan_deadline
    # batches bigger than the target: a slice of ids the plan could not cut (its ids cannot be told apart, or they
    # continue with a character it does not look at), which is the usual reason one call has too much to do
    oversized = [
        {
            "space": item["data"]["space"],
            "kinds": item["data"]["kinds"],
            "leaves": item["data"]["leaves"],
            "count": item["weight"],
        }
        for item in items
        if item["data"]["action"] == "compute_batch" and item["weight"] > _target_of(item["data"]["kinds"], cfg)
    ][:10]
    # a configured view that holds nothing in any facility still shows up, as not applicable, in every facility
    empty = {key for key, by_space in link_counts.items() if not any(by_space.values())}
    nothing = writer.extra_link_rows(count_links(links, {}, facilities, empty_views=empty) if empty else {}, facilities)
    found, location_warnings = locations.read(client, facilities)
    nothing += writer.location_rows(found)
    warnings = [*no_source_warnings(_facility_totals(scoped_by_kind, core), unavailable), *location_warnings]
    if rules is not None:
        warnings += rule_warnings(rules)
    start = [("run:started", writer.run_row(run_id, run_ts, "started", scope.label())[2])]
    writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, start)
    written = writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, nothing)
    cells = None
    if rules is not None:  # before any piece starts: the pieces read the rules back
        written += store_rules(client, cfg, run_id, run_ts, rules)
        cells = json.dumps({"ruleCheck": check_of(rules).part()}, separators=(",", ":"))
    part = writer.run_part_row(None, "plan", encode_warnings(warnings), written, cells)
    writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, [part])
    summary: dict[str, Any] = {
        "status": "succeeded",
        "action": "plan",
        "runId": run_id,
        "runTimestamp": common["runTimestamp"],
        "shardCount": len(tasks),
        "facilities": len(facilities),
        "locations": len(found),
        "batches": sum(1 for task in tasks if task["parameters"]["function"]["data"]["action"] == "compute_batch"),
        "scope": scope.to_payload(),
        # True when the plan ran out of its time to cut big kinds into slices, so some batches exceed the target
        "splitDeadlineReached": split_deadline_reached,
        "oversizedBatches": oversized,
        "timing": _timing(),
        "tasks": tasks,
    }
    if rules is not None:
        summary["exclusionRules"] = {"applied": rules.count, "skipped": len(rules.skipped)}
    return summary


def _non_default(config: dict[str, Any] | None, without: tuple[str, ...] = ()) -> dict[str, Any]:
    """Only the settings that differ from the function's defaults, which every task carries: a task's size counts,
    because what the plan returns may not exceed a task's output limit, and a smaller task lets the run have more of
    them. `without` names settings that no task carries at all: the exclusion rules, which are stored once."""
    return {
        key: value
        for key, value in (config or {}).items()
        if key not in without and (DEFAULT_CONFIG.get(key) != value or key not in DEFAULT_CONFIG)
    }


def _target_of(kinds: list[str], cfg: RunConfig) -> int:
    """The most instances a batch of these kinds should hold."""
    if kinds == ["timeseries"]:
        return min(cfg["shardTargetEntities"], cfg["shardTargetTimeSeries"])
    return cfg["shardTargetEntities"]


def _piece(payload: dict[str, Any]) -> tuple[str, datetime, int]:
    return payload["runId"], _parse_iso(payload["runTimestamp"]), int(payload["shard"])


def _export_part(
    client: CogniteClient, cfg: RunConfig, payload: dict[str, Any], rows: list[tuple[str, ...]]
) -> list[dict[str, Any]]:
    """Uploads the piece's items for the workbook (cq.export). -> a warning when that failed: it never fails the run."""
    try:
        dataset = export.data_set_id(client, cfg)
        if dataset is not None:
            export.write_part(client, dataset, payload["runId"], int(payload["shard"]), rows)
    except CogniteAPIError as error:
        message = f"The unlinked items of one part of the run could not be exported: {error.message}"
        return [{"code": "export-failed", "message": message, "subject": "unlinked-items"}]
    return []


def _finish_piece(
    client: CogniteClient,
    cfg: RunConfig,
    payload: dict[str, Any],
    detail: str,
    rows: list[Row],
    warnings: list[dict[str, Any]],
    export_rows: list[tuple[str, ...]] | None = None,
) -> int:
    """Writes the rows of a piece, then its `runPart` record last: the record is how `finalize` knows it finished."""
    run_id, run_ts, shard = _piece(payload)
    if export_rows is not None:
        phase("uploading the unlinked items of the piece for the workbook")
        warnings = [*warnings, *_export_part(client, cfg, payload, export_rows)]
    phase("writing the rows of the piece to the stream")
    written = writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, rows)
    part = writer.run_part_row(shard, detail, encode_warnings(warnings), written)
    writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, [part])
    return written


def _timing(**seconds: float) -> dict[str, Any]:
    """Where a call's time went, for its output (a call that succeeds leaves no log): seconds per step, and what made
    reads slower than a plain read (cq.resilience.note): failed requests, fallbacks, restarts."""
    timing: dict[str, Any] = {
        "seconds": {name: round(value, 1) for name, value in {**seconds, "total": resilience.elapsed()}.items()},
        "resources": measure.resources(),
    }
    if events := resilience.events():
        timing["events"] = events
    return timing


def _custom_view_fields(fields: Mapping[str, frozenset[str]]) -> dict[str, frozenset[str]]:
    """The part of `fields` that is for the views of the config file (`model/View`), which are read apart from the Core
    kinds."""
    return {target: names for target, names in fields.items() if "/" in target}


def _core_fields(fields: Mapping[str, frozenset[str]]) -> dict[str, frozenset[str]]:
    """The part of `fields` that is for the Core kinds, which `load_shard` and `load_batch` read."""
    return {kind: names for kind, names in fields.items() if "/" not in kind}


def _shard_data(
    client: CogniteClient,
    spaces: dict[str, str],
    kinds: frozenset[str] | None,
    fields: Mapping[str, frozenset[str]],
) -> LoadedData:
    """`load_shard`. A piece whose rules need no more of the Core kinds makes exactly the call it always made."""
    if core := _core_fields(fields):
        return load_shard(client, spaces, kinds, core)
    return load_shard(client, spaces) if kinds is None else load_shard(client, spaces, kinds)


def compute_shard(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Step two, once per shard and in parallel: counts the shard's whole facility spaces and appends their rows."""
    require_resources(cfg, writes=True)
    spaces: dict[str, str] = payload.get("spaces") or {}
    extra_spaces: dict[str, str] = payload.get("extraSpaces") or {}

    def count() -> tuple[list[Row], list[dict[str, Any]], list[tuple[str, ...]]]:
        main_rows: list[Row] = []
        warnings: list[dict[str, Any]] = []
        listed: list[tuple[str, ...]] = []
        links = parse_extra_links(payload.get("extraLinks"))
        scope = parse_scope(payload.get("scope"), links_given=bool(links))
        # the rules the plan stored, which this piece must have in full (cq.rule_store); None when the run has none
        rules = rules_for_piece(client, cfg, payload, _parse_iso(payload["runTimestamp"]))
        fields = needed_fields(rules) if rules is not None else {}
        if spaces and scope.kinds != frozenset():
            if scope.kinds is None:
                phase("reading the shard's entities")
                data = _shard_data(client, spaces, None, fields)
                phase("counting")
                result = compute(data, cfg, latest_datapoints(client, data), rules=rules)
                left_to_the_plan: tuple[str, ...] = ("no-source-entities",)  # the plan says that, for the run
            else:
                # some dimensions only: read their kinds (and the assets the grain of an entity comes from, when it
                # does),
                # count their kinds, and keep what belongs to the dimensions of the scope
                needed = scope.kinds | ({"assets"} if _grain_needs_assets(cfg) else frozenset())
                phase("reading the shard's entities")
                data = _shard_data(client, spaces, needed, fields)
                phase("counting")
                counted = compute(data, cfg, latest_datapoints(client, data), kinds=scope.kinds, rules=rules)
                result = filter_result(counted, scope)
                left_to_the_plan = _NOT_FROM_A_BATCH
            main_rows = build_rows(result, cfg)
            listed = [*export.item_rows(result["drilldown"]), *export.summary_rows(result["agg"])]
            warnings = [w for w in result["warnings"] if w["code"] not in left_to_the_plan]
        if links and extra_spaces:
            phase("reading the configured views")
            custom = _custom_view_fields(fields)
            breakdowns = parse_breakdowns(payload.get("extraLinks"))
            if custom:
                nodes = load_extra_links(client, links, list(extra_spaces), fields=custom, **_split_by(breakdowns))
            else:
                nodes = load_extra_links(client, links, list(extra_spaces), **_split_by(breakdowns))
            excluded = excluded_link_nodes(links, nodes, rules)
            gaps = find_gaps(links, nodes, extra_spaces, excluded)
            # the plan writes the rows of a view that is empty everywhere, so nothing is filled in here
            main_rows += writer.extra_link_rows(count_links(links, nodes, extra_spaces, set(), excluded), extra_spaces)
            main_rows += writer.extra_link_gap_rows(gaps, extra_spaces, cfg["drilldownCap"])
            main_rows += writer.exclusion_rows(link_exclusion_counts(extra_spaces, excluded))
            main_rows += writer.breakdown_rows(break_down(breakdowns, nodes, extra_spaces, excluded), extra_spaces)
            warnings = [*warnings, *extra_link_truncation_warnings(gaps, cfg["drilldownCap"])]
            listed += export.item_rows([], gaps)
        return main_rows, warnings, listed

    started_at = time.monotonic()
    main_rows, warnings, listed = watched(lambda: patiently(count))
    counted_at = time.monotonic()
    written = watched(lambda: _finish_piece(client, cfg, payload, "shard", main_rows, warnings, listed), reserve=0.0)
    return {
        "status": "succeeded",
        "action": "compute_shard",
        "shard": int(payload["shard"]),
        "rowsWritten": written,
        "spaces": sorted(extra_spaces),
        "timing": _timing(count=counted_at - started_at, write=time.monotonic() - counted_at),
    }


# What a batch leaves to the plan or cannot say: whether a kind exists anywhere, and why a metric has nothing to
# measure.
_NOT_FROM_A_BATCH = ("no-source-entities", "metric-not-applicable")


def compute_batch(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Step two for a big space, once per batch and in parallel: counts some kinds, or one slice of one kind, of a
    space.

    What the batch's entities link to outside it is looked up (cq.lookups), so the numbers add up to those of counting
    the whole space. The rows of a kind are written by the batches of that kind only; their keys carry the batch number.
    """
    require_resources(cfg, writes=True)
    space, facility = payload["space"], payload["facility"]
    kinds = frozenset(payload.get("kinds") or [])
    views = payload.get("views") or []
    leaves: list[Leaf] = [(kind, text) for kind, text in payload.get("leaves") or []]
    shard = int(payload["shard"])

    def count() -> tuple[list[Row], list[dict[str, Any]], list[tuple[str, ...]]]:
        flt = batch_filter(leaves, edge=kinds == frozenset({"annotations"})) if leaves else None
        # the cap on a drill-down list is per space; the batches of one kind share it
        counted = {**cfg, "drilldownCap": max(1, cfg["drilldownCap"] // max(1, int(payload.get("groupBatches") or 1)))}
        main_rows: list[Row] = []
        warnings: list[dict[str, Any]] = []
        listed: list[tuple[str, ...]] = []
        rules = rules_for_piece(client, cfg, payload, _parse_iso(payload["runTimestamp"]))
        fields = needed_fields(rules) if rules is not None else {}
        if kinds:
            phase(f"reading the batch's entities ({', '.join(sorted(kinds))})")
            if core := _core_fields(fields):
                data = load_batch(client, space, facility, kinds, flt, core)
            else:
                data = load_batch(client, space, facility, kinds, flt)
            phase("looking up what the batch links to outside it")
            cross = fetch_cross(client, data, counted, kinds, space)  # type: ignore[arg-type]
            phase("counting")
            result = compute(
                data,  # type: ignore[arg-type]
                counted,  # type: ignore[arg-type]
                latest_datapoints(client, data),
                kinds=kinds,
                cross=cross,
                rules=rules,
            )
            result = filter_result(result, parse_scope(payload.get("scope"), links_given=None))
            main_rows = build_rows(result, counted)  # type: ignore[arg-type]
            listed = [*export.item_rows(result["drilldown"]), *export.summary_rows(result["agg"])]
            warnings = [w for w in result["warnings"] if w["code"] not in _NOT_FROM_A_BATCH]
        links = parse_extra_links(payload.get("extraLinks"))
        for model, view in views:
            of_view = [link for link in links if link["model"] == model and link["view"] == view]
            split = [b for b in parse_breakdowns(payload.get("extraLinks")) if (b["model"], b["view"]) == (model, view)]
            phase(f"reading the configured view {view}")
            custom = _custom_view_fields(fields)
            if custom:
                nodes = load_extra_links(client, of_view, [space], flt, fields=custom, **_split_by(split))
            else:
                nodes = load_extra_links(client, of_view, [space], flt, **_split_by(split))
            excluded = excluded_link_nodes(of_view, nodes, rules)
            gaps = find_gaps(of_view, nodes, {space: facility}, excluded)
            main_rows += writer.extra_link_rows(
                count_links(of_view, nodes, {space: facility}, set(), excluded), {space: facility}
            )
            main_rows += writer.exclusion_rows(link_exclusion_counts({space: facility}, excluded))
            main_rows += writer.breakdown_rows(break_down(split, nodes, {space: facility}, excluded), {space: facility})
            main_rows += writer.extra_link_gap_rows(gaps, {space: facility}, counted["drilldownCap"])  # type: ignore[arg-type]
            warnings = [*warnings, *extra_link_truncation_warnings(gaps, counted["drilldownCap"])]  # type: ignore[arg-type]
            listed += export.item_rows([], gaps)
        return main_rows, warnings, listed

    started_at = time.monotonic()
    main_rows, warnings, listed = watched(lambda: patiently(count))
    counted_at = time.monotonic()
    rekeyed = _rekey(main_rows, shard)
    written = watched(lambda: _finish_piece(client, cfg, payload, "batch", rekeyed, warnings, listed), reserve=0.0)
    return {
        "status": "succeeded",
        "action": "compute_batch",
        "shard": shard,
        "rowsWritten": written,
        "space": space,
        "timing": _timing(count=counted_at - started_at, write=time.monotonic() - counted_at),
    }


PART_WAIT_SECONDS = 120
PART_POLL_SECONDS = 5


def read_run_parts(
    client: CogniteClient, cfg: RunConfig, run_id: str, run_ts: datetime, expected: int
) -> list[RowProps]:
    """The `runPart` records of a run: the plan's, if there is one, and one for each of the `expected` pieces.

    Waits briefly for them, since a record is searchable a moment after it is written. Raises when a piece has not
    reported by then: the run is then not completed, so it is never shown.
    """
    deadline = time.monotonic() + PART_WAIT_SECONDS
    while True:
        parts = {props["entityId"]: props for _id, props in read_run_rows(client, cfg, run_id, run_ts, "runPart")}
        if all(f"shard-{index}" in parts for index in range(expected)):
            return [
                *([parts["plan"]] if "plan" in parts else []),
                *(parts[f"shard-{index}"] for index in range(expected)),
            ]
        if time.monotonic() >= deadline:
            missing = [index for index in range(expected) if f"shard-{index}" not in parts]
            raise MissingInputError(
                f"{len(missing)} of {expected} calls have not reported (numbers {missing}). "
                "The run is not completed, so it is never shown."
            )
        time.sleep(PART_POLL_SECONDS)


def _rule_check_of(parts: list[RowProps]) -> RuleCheck | None:
    """What the plan said about the rules of the run in its own part record, or None when the run has no rules."""
    for part in parts:
        if part.get("entityId") == "plan" and part.get("cellsJson"):
            try:
                cells = json.loads(part["cellsJson"])
            except json.JSONDecodeError:
                return None
            return RuleCheck.from_mapping(cells.get("ruleCheck")) if isinstance(cells, dict) else None
    return None


def finalize(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Step three: when every piece has reported, writes the complete marker with the run's warnings and row count."""
    require_resources(cfg, writes=True)
    run_id, run_ts = payload["runId"], _parse_iso(payload["runTimestamp"])
    expected = int(payload["shardCount"])
    parts = read_run_parts(client, cfg, run_id, run_ts, expected)
    check = _rule_check_of(parts)
    if check is not None:  # the plan wrote rule rows: the run is not complete without them
        verify_stored(client, cfg, run_id, run_ts, check)
    warnings = merge_warnings([json.loads(part["warnings"]) if part.get("warnings") else [] for part in parts])
    rows_written = sum(int(part.get("rowsWritten") or 0) for part in parts)
    scope = parse_scope(payload.get("scope"), links_given=None)
    marker = writer.run_row(
        run_id, run_ts, "complete", scope.label(), warnings=encode_warnings(warnings), rows_written=rows_written
    )
    writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, [("run:complete", marker[2])])
    return {
        "status": "succeeded",
        "action": "finalize",
        "runId": run_id,
        "pieces": expected,
        "scope": scope.label(),
        "rowsWritten": rows_written,
        "warnings": warnings,
    }


def export_workbook(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Step four, after the run is complete: the workbook of every unlinked item of the run (cq.export).

    It is separate from `finalize` so that a slow or failed export never keeps a run from completing.
    """
    scope = parse_scope(payload.get("scope"), links_given=None)
    built = export.build_workbook(
        client,
        cfg,
        payload["runId"],
        int(payload["shardCount"]),
        measured=scope.measured,
        keep_parts=bool(payload.get("keepParts")),
    )
    return {"status": "succeeded", "action": "export", **built}


def validate(client: CogniteClient, cfg: RunConfig, payload: dict[str, Any]) -> dict[str, Any]:
    """Dry check of what compute_metrics would write: totals per metric, no writes."""
    require_resources(cfg, writes=False)
    rules = effective_rules(client, cfg, payload)
    data, result = _run_with(client, cfg, rules)
    totals: dict[str, dict[str, int]] = {}
    for (metric, *_, sub), (e, p, i, _value_sum) in result["agg"].items():
        t = totals.setdefault(f"{metric}{'/' + sub if sub else ''}", {"eligible": 0, "passing": 0, "issue": 0})
        t["eligible"] += e
        t["passing"] += p
        t["issue"] += i
    response: dict[str, Any] = {
        "status": "succeeded",
        "action": "validate",
        "facilities": data["facility_spaces"],
        "metrics": totals,
        "warnings": result["warnings"],
    }
    if rules is not None:
        response["warnings"] = [*result["warnings"], *rule_warnings(rules)]
        response["rules"] = rule_summary(rules, result["exclusions"])
    return response
