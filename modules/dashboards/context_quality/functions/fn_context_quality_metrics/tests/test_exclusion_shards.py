"""Exclusion rules in a run split into plan, shards and finalize (spec 001, sections 5.3, 7 and 9): the plan decides the
rules and stores them once, every piece reads them back by run and refuses to count with fewer than the plan decided,
the tasks carry no rules, and a run without rules is exactly what it was."""

import json
from datetime import UTC, datetime
from typing import Any

import pytest
from cq import rule_run, rule_store, runner, writer
from cq.config import build_config
from cq.cross import full_cross
from cq.exclusion_rules import MAX_RULES, FieldCatalog, ParsedRules, parse_rules
from cq.metrics import compute
from cq.rule_run import rule_records
from cq.rule_store import RuleCheck, RuleMismatchError, check_of, store_rules
from parity_dataset import FACILITIES, A, build_dataset
from sample_rules import SAMPLE_RESOURCES
from test_fanned_out_run import CFG, FUNCTION, RUN_ID, RUN_TS, data_of, plan_world
from test_runner import props, records

KINDS = ("assets", "equipment", "timeSeries", "files", "objects3d", "workOrders", "notifications", "annotations")
CATALOG: FieldCatalog = {kind: {"name": "text"} for kind in KINDS}
RUN_AT = datetime(2026, 10, 13, 5, 34, 25, tzinfo=UTC)
EQUIPMENT = {"label": "Old", "appliesTo": "equipment", "field": "externalId", "operator": "startsWith", "value": "e-1"}
FILES = {"label": "Files", "appliesTo": "files", "field": "externalId", "operator": "startsWith", "value": "f-"}
BY_NAME = {"label": "Named", "appliesTo": "equipment", "field": "name", "operator": "contains", "value": "E-"}
TYPO = {"label": "Typo", "appliesTo": "files", "field": "descripton", "operator": "equals", "value": "x"}


class StoreClient:
    """Records the writes, and answers the Records filter with what was written, as the stream does. `reads` lets a
    test say how many of the matching records each successive read may see (None is all of them): a stream that has not
    caught up."""

    def __init__(self, reads: list[int | None] | None = None) -> None:
        self.config = type("Config", (), {"project": "test-project"})()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.reads = list(reads or [])
        self.filters = 0

    def post(self, url: str, json: dict[str, Any]) -> Any:
        if not url.endswith("/records/filter"):
            self.calls.append((url, json))
            return None
        self.filters += 1
        wanted = {c["equals"]["property"][2]: c["equals"]["value"] for c in json["filter"]["and"]}
        schema, container = json["sources"][0]["source"]["space"], json["sources"][0]["source"]["externalId"]
        found = [
            {"externalId": item["externalId"], "properties": {schema: {container: props(item)}}}
            for item in records(self)  # type: ignore[arg-type]
            if all(props(item).get(name) == value for name, value in wanted.items())
        ]
        limit = self.reads.pop(0) if self.reads else None
        shown = found if limit is None else found[:limit]
        return type("Response", (), {"json": lambda _self: {"items": shown}})()


def rules_of(*raw: dict[str, object]) -> ParsedRules:
    return parse_rules([list(raw)], CATALOG)


@pytest.fixture(autouse=True)
def reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """The parity dataset instead of CDF, a catalog of the Core kinds, and no waiting for a lagging stream."""
    _data, latest, _now = build_dataset()
    monkeypatch.setattr(runner, "load_shard", lambda _client, spaces, kinds=None, fields=None: data_of(spaces))
    monkeypatch.setattr(runner, "latest_datapoints", lambda _client, _data: latest)
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: CATALOG)
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: ({}, {}))
    monkeypatch.setattr(rule_store, "RULE_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(rule_store, "RULE_POLL_SECONDS", 0.0)


def piece(client: StoreClient, spaces: dict[str, str], shard: int, check: RuleCheck | None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": shard,
        "shardCount": 2,
        "spaces": spaces,
        "extraSpaces": spaces,
    }
    if check is not None:
        payload["ruleCheck"] = check.shared()
    return runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]


def stored(*raw: dict[str, object]) -> tuple[StoreClient, RuleCheck, ParsedRules]:
    """A client whose stream already holds the rules of the run, as the plan writes them."""
    parsed = rules_of(*raw)
    client = StoreClient()
    store_rules(client, CFG, RUN_ID, RUN_AT, parsed)  # type: ignore[arg-type]
    return client, check_of(parsed), parsed


def rows_of(client: StoreClient, kind: str) -> list[dict[str, Any]]:
    """The properties of the rows of one kind that were written."""
    return [props(item) for item in records(client) if props(item)["rowKind"] == kind]  # type: ignore[arg-type]


def exclusion_counts(client: StoreClient) -> dict[tuple[str, str], int]:
    counts: dict[tuple[str, str], int] = {}
    for item in records(client):  # type: ignore[arg-type]
        row = props(item)
        if row["rowKind"] == "exclusion":
            key = (row["dimensionId"], row["exclusionCategory"])
            counts[key] = counts.get(key, 0) + row["excludedCount"]
    return counts


# ---- the plan


def plan_with(
    monkeypatch: pytest.MonkeyPatch,
    config: dict[str, Any] | None = None,
    payload: dict[str, Any] | None = None,
    **cfg: Any,
) -> tuple[StoreClient, dict[str, Any]]:
    plan_world(monkeypatch)
    client = StoreClient()
    config = {**SAMPLE_RESOURCES, **cfg}
    out = runner.plan(
        client,  # type: ignore[arg-type]
        build_config(config),
        {"functionExternalId": FUNCTION, **({"config": config} if config else {}), **(payload or {})},
    )
    return client, out


def task_data(out: dict[str, Any]) -> list[dict[str, Any]]:
    return [task["parameters"]["function"]["data"] for task in out["tasks"]]


def normalised(tasks: list[dict[str, Any]], drop: tuple[str, ...] = ()) -> str:
    """The tasks as text, without what is new in every run (its id and timestamp) and without the keys in `drop`."""
    first = tasks[0]["parameters"]["function"]["data"]
    copy = json.loads(json.dumps(tasks))
    for task in copy:
        data = task["parameters"]["function"]["data"]
        data["runId"], data["runTimestamp"] = "-", "-"
        for key in drop:
            data.pop(key, None)
    assert first["runId"] != "-"
    return json.dumps(copy, sort_keys=True)


def test_the_plan_stores_the_rules_once_and_puts_only_their_count_and_hash_in_the_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, out = plan_with(monkeypatch, exclusionRules=[EQUIPMENT], payload={"exclusionRules": [TYPO, FILES]})

    rule_rows = rows_of(client, "exclusionRule")
    assert [json.loads(row["ruleDefinition"])["status"] for row in rule_rows] == ["applied", "skipped", "applied"]
    parsed = rules_of(EQUIPMENT, TYPO, FILES)
    for data in task_data(out):
        assert data["ruleCheck"] == {"count": 2, "digest": parsed.digest}
        assert "exclusionRules" not in data  # the file's rules are in the stream, not in the task


def test_a_rule_row_says_whether_the_rule_came_from_the_deployment_or_the_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _out = plan_with(monkeypatch, exclusionRules=[EQUIPMENT], payload={"exclusionRules": [TYPO, FILES]})

    sources = [json.loads(row["ruleDefinition"])["source"] for row in rows_of(client, "exclusionRule")]
    assert sources == ["deployment", "file", "file"]


def test_the_deployments_rules_are_not_copied_into_the_tasks_through_the_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _client, out = plan_with(monkeypatch, exclusionRules=[EQUIPMENT], shardTargetEntities=45)

    for data in task_data(out):
        assert "exclusionRules" not in data["config"]
        assert data["config"]["shardTargetEntities"] == 45  # the settings that differ still travel


def test_the_tasks_with_rules_are_those_without_them_and_the_check_and_nothing_else(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _client, plain = plan_with(monkeypatch)
    _client, ruled = plan_with(monkeypatch, exclusionRules=[EQUIPMENT, FILES])

    assert normalised(plain["tasks"]) == normalised(ruled["tasks"], drop=("ruleCheck",))
    # each task carries the check and nothing more: a few bytes, whatever the rules are
    per_task = len(', "ruleCheck": ' + json.dumps(check_of(rules_of(EQUIPMENT, FILES)).shared()))
    assert len(json.dumps(ruled["tasks"])) - len(json.dumps(plain["tasks"])) == per_task * len(ruled["tasks"])


def test_a_plan_without_rules_reads_and_writes_nothing_for_them_and_its_tasks_are_as_they_were(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def not_read(_client: Any) -> FieldCatalog:
        raise AssertionError("the fields of the views were read for a run without rules")

    monkeypatch.setattr(rule_run, "core_catalog", not_read)
    client, out = plan_with(monkeypatch, exclusionRules=[], payload={"exclusionRules": None})

    assert not [item for item in records(client) if props(item)["rowKind"] == "exclusionRule"]  # type: ignore[arg-type]
    assert all("ruleCheck" not in data for data in task_data(out))
    assert "exclusionRules" not in out
    plan_part = next(iter(rows_of(client, "runPart")))
    assert "cellsJson" not in plan_part


def test_rules_that_are_all_skipped_leave_the_tasks_as_they_were_but_are_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _client, plain = plan_with(monkeypatch)
    client, skipped = plan_with(monkeypatch, exclusionRules=[TYPO])

    assert all("ruleCheck" not in data for data in task_data(skipped))  # nothing applies: no piece has to read anything
    assert normalised(plain["tasks"]) == normalised(skipped["tasks"])
    rule_rows = rows_of(client, "exclusionRule")
    assert [json.loads(row["ruleDefinition"])["status"] for row in rule_rows] == ["skipped"]


def test_the_plan_records_the_rows_for_finalize_and_the_skipped_rules_as_warnings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _out = plan_with(monkeypatch, exclusionRules=[EQUIPMENT, TYPO])

    plan_part = next(iter(rows_of(client, "runPart")))
    cells = json.loads(plan_part["cellsJson"])["ruleCheck"]
    assert (cells["count"], cells["rows"]) == (1, 2)  # one applies, two rows in all
    warnings = json.loads(plan_part["warnings"])
    assert [w["subject"] for w in warnings if w["code"] == "exclusion-rule-skipped"] == ["Typo"]
    written = [item for item in records(client) if props(item)["rowKind"] != "runPart"]  # type: ignore[arg-type]
    assert plan_part["rowsWritten"] == len(written) - 1  # without the started marker; the two rule rows are counted


def test_a_rule_that_is_too_large_stops_the_plan_before_anything_is_written(monkeypatch: pytest.MonkeyPatch) -> None:
    big = [{**FILES, "label": f"r{n}", "operator": "in", "value": ["x" * 100] * 100} for n in range(12)]
    plan_world(monkeypatch)
    client = StoreClient()

    with pytest.raises(ValueError, match="startsWith"):
        runner.plan(client, CFG, {"functionExternalId": FUNCTION, "exclusionRules": big})  # type: ignore[arg-type]

    assert client.calls == []


def test_more_rules_than_the_stream_can_return_in_one_read_stop_the_plan_before_anything_is_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    many = [{**FILES, "label": f"rule {n}"} for n in range(MAX_RULES + 1)]  # each is a row, and a read returns 1000
    plan_world(monkeypatch)
    client = StoreClient()

    with pytest.raises(ValueError, match=f"{MAX_RULES} rules"):
        runner.plan(client, CFG, {"functionExternalId": FUNCTION, "exclusionRules": many})  # type: ignore[arg-type]

    assert client.calls == []


def test_a_plan_started_without_the_key_has_no_rules_from_a_file(monkeypatch: pytest.MonkeyPatch) -> None:
    client, out = plan_with(monkeypatch, payload={"exclusionRules": "${workflow.input.exclusionRules}"})

    assert not [item for item in records(client) if props(item)["rowKind"] == "exclusionRule"]  # type: ignore[arg-type]
    assert all("ruleCheck" not in data for data in task_data(out))
    assert out["shardCount"] == len(out["tasks"])


def test_the_plan_gives_the_rules_the_links_the_shards_will_have(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[Any] = []
    monkeypatch.setattr(rule_run, "link_views", lambda _client, links: (asked.append(list(links)) or {}, {}))
    links = [{"model": "plant:Plant:v1", "links": ["Pump.owner"]}]
    view_rule = {**FILES, "label": "Pumps", "appliesTo": "Pump"}  # a view of the file

    plan_with(monkeypatch, payload={"exclusionRules": [view_rule], "extraLinks": links, "scope": "all"})

    # a run for every dimension but not for the links: its tasks carry no links, so the rules must not see them either
    assert asked == [[]]


# ---- a piece reads the rules back and counts with them


def test_a_shard_applies_the_rules_it_reads_back_and_the_counts_are_those_of_counting_the_spaces_together() -> None:
    client, check, parsed = stored(EQUIPMENT, FILES)
    for index, (space, name) in enumerate(FACILITIES.items()):
        piece(client, {space: name}, index, check)

    whole, latest, now = build_dataset()
    expected = compute(whole, CFG, latest, now=now, rules=parsed)  # type: ignore[arg-type]
    together: dict[tuple[str, str], int] = {}
    for (dimension, category, *_), count in expected["exclusions"].items():
        together[(dimension, category)] = together.get((dimension, category), 0) + count
    sharded = {key: count for key, count in exclusion_counts(client).items() if key[1].startswith("rule:")}
    assert sharded == {key: count for key, count in together.items() if key[1].startswith("rule:")}
    assert sharded  # and there is something to compare


def test_a_shard_with_a_rule_on_a_field_reads_that_field(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[Any] = []

    def load_shard(_client: Any, spaces: dict[str, str], kinds: Any = None, fields: Any = None) -> dict[str, Any]:
        asked.append(fields)
        data = data_of(spaces)
        for entity in data["equipment"]:
            entity["extra"] = {"name": entity["name"]}
        return data

    monkeypatch.setattr(runner, "load_shard", load_shard)
    client, check, _parsed = stored(BY_NAME)

    piece(client, {A: FACILITIES[A]}, 0, check)

    assert asked == [{"equipment": frozenset({"name"})}]
    assert exclusion_counts(client)[("equipment-asset", "rule:Named")] == 4  # E-1 to E-4 of facility A


def test_a_shard_of_a_run_without_rules_reads_nothing_back_and_reads_as_it_always_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        runner,
        "load_shard",
        lambda _client, spaces: calls.append((spaces,)) or data_of(spaces),  # takes no more
    )
    client = StoreClient()

    piece(client, {A: FACILITIES[A]}, 0, None)

    assert client.filters == 0  # nothing was read back from the stream
    assert len(calls) == 1


def test_a_piece_fails_when_the_stream_shows_fewer_rules_than_the_plan_decided() -> None:
    client, check, _parsed = stored(EQUIPMENT, FILES)
    client.reads = [1] * 20  # every read sees one of the two rules: the stream has not caught up

    with pytest.raises(RuleMismatchError, match="2 rules"):
        piece(client, {A: FACILITIES[A]}, 0, check)

    assert not [item for item in records(client) if props(item)["rowKind"] != "exclusionRule"]  # type: ignore[arg-type]


def test_a_piece_fails_when_the_rules_it_reads_are_not_those_the_plan_hashed() -> None:
    client, check, _parsed = stored(EQUIPMENT, FILES)

    with pytest.raises(RuleMismatchError):
        piece(client, {A: FACILITIES[A]}, 0, RuleCheck(check.count, "0" * 12, check.rows))


@pytest.mark.parametrize("broken", [{}, {"count": "2", "digest": "x"}, {"count": 2}, "two rules", [2, "x"], 2])
def test_a_check_that_is_there_but_cannot_be_read_stops_the_piece_instead_of_counting_without_rules(
    broken: object,
) -> None:
    client, _check, _parsed = stored(EQUIPMENT)
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 0,
        "shardCount": 2,
        "spaces": {A: FACILITIES[A]},
        "extraSpaces": {A: FACILITIES[A]},
        "ruleCheck": broken,
    }

    with pytest.raises(RuleMismatchError, match="cannot be read"):
        runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]

    assert not [item for item in records(client) if props(item)["rowKind"] != "exclusionRule"]  # type: ignore[arg-type]


def test_a_stream_that_catches_up_on_the_second_read_gives_the_right_count(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rule_store, "RULE_WAIT_SECONDS", 30.0)
    client, check, _parsed = stored(EQUIPMENT, FILES)
    client.reads = [0, 1]  # the first read sees none of the rules and the second one of them, then all

    piece(client, {A: FACILITIES[A]}, 0, check)

    assert client.filters == 3
    assert exclusion_counts(client)[("equipment-asset", "rule:Old")] == 1


def test_the_rules_are_read_in_the_order_they_were_written_whatever_order_the_stream_answers() -> None:
    client, check, _parsed = stored(FILES, EQUIPMENT)  # position 0 is the files rule
    original = client.post

    def reversed_answer(url: str, json: dict[str, Any]) -> Any:
        response = original(url, json)
        if response is None:
            return None
        items = list(reversed(response.json()["items"]))
        return type("Response", (), {"json": lambda _self: {"items": items}})()

    client.post = reversed_answer  # type: ignore[method-assign]

    piece(client, {A: FACILITIES[A]}, 0, check)  # the digest depends on the order: a wrong order would not match


# ---- a batch


def test_a_batch_applies_the_rules_and_its_rows_are_keyed_by_its_number(monkeypatch: pytest.MonkeyPatch) -> None:
    def load_batch(
        _client: Any, space: str, facility: str, kinds: frozenset[str], flt: Any = None, fields: Any = None
    ) -> dict[str, Any]:
        data = data_of({space: facility})
        for kind in ("assets", "timeseries", "files", "objects3d", "work_orders", "notifications", "annotations"):
            data[kind] = []
        return data

    monkeypatch.setattr(runner, "load_batch", load_batch)
    monkeypatch.setattr(runner, "fetch_cross", lambda *_a, **_k: full_cross(build_dataset()[0]))
    client, check, _parsed = stored(EQUIPMENT)
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 3,
        "shardCount": 4,
        "space": A,
        "facility": FACILITIES[A],
        "kinds": ["equipment"],
        "leaves": [],
        "views": [],
        "ruleCheck": check.shared(),
    }

    runner.compute_batch(client, CFG, payload)  # type: ignore[arg-type]

    rows = [item for item in records(client) if props(item)["rowKind"] == "exclusion"]  # type: ignore[arg-type]
    assert [props(item)["exclusionCategory"] for item in rows] == ["rule:Old"]
    assert all(item["externalId"].endswith("|p3") for item in rows)


# ---- finalize


def parts_with_plan(check: RuleCheck | None, monkeypatch: pytest.MonkeyPatch) -> None:
    plan_row: dict[str, Any] = {"entityId": "plan", "rowsWritten": 2}
    if check is not None:
        plan_row["cellsJson"] = json.dumps({"ruleCheck": check.part()})
    shard_row = {"entityId": "shard-0", "rowsWritten": 5}
    monkeypatch.setattr(runner, "read_run_parts", lambda *_a, **_k: [plan_row, shard_row])


def finalize(client: StoreClient) -> dict[str, Any]:
    payload = {"runId": RUN_ID, "runTimestamp": RUN_TS, "shardCount": 1}
    return runner.finalize(client, CFG, payload)  # type: ignore[arg-type]


def test_finalize_completes_the_run_when_all_the_rule_rows_are_there(monkeypatch: pytest.MonkeyPatch) -> None:
    client, check, _parsed = stored(EQUIPMENT, TYPO)
    parts_with_plan(check, monkeypatch)

    summary = finalize(client)

    assert summary["status"] == "succeeded"
    assert props(records(client)[-1])["status"] == "complete"  # type: ignore[arg-type]


def test_finalize_does_not_complete_a_run_whose_rule_rows_are_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    client, check, _parsed = stored(EQUIPMENT, TYPO)
    parts_with_plan(check, monkeypatch)
    client.reads = [1] * 20

    with pytest.raises(RuleMismatchError, match="2 rows"):
        finalize(client)

    assert not [item for item in records(client) if props(item)["rowKind"] == "run"]  # type: ignore[arg-type]


def test_finalize_of_a_run_without_rules_reads_no_rule_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    parts_with_plan(None, monkeypatch)
    client = StoreClient()

    finalize(client)

    assert client.filters == 0


def test_the_check_has_a_short_form_for_the_tasks_and_a_longer_one_for_finalize() -> None:
    check = check_of(rules_of(EQUIPMENT, TYPO, FILES))

    assert check.shared() == {"count": 2, "digest": check.digest}
    assert check.part() == {"count": 2, "digest": check.digest, "rows": 3}
    assert len(check.digest) == 12
    assert len(writer.exclusion_rule_rows(rule_records(rules_of(EQUIPMENT, TYPO, FILES)))) == 3


# ---- the views of the config file, in a shard and in a batch

MODEL = "plant:Plant:v1"
PUMP = f"{MODEL}/Pump"
PUMPS = {PUMP: {"facilityCode": "text"}}
NORTH = {"label": "North", "appliesTo": "Pump", "field": "facilityCode", "operator": "equals", "value": "north"}
LINKS = [{"model": MODEL, "links": ["Pump.owner"]}]
REF = {"space": "r", "externalId": "t"}


def pump_nodes() -> dict[tuple[str, str], list[tuple[str, str, dict[str, Any]]]]:
    return {
        (MODEL, "Pump"): [
            (A, "p-1", {"facilityCode": "North", "owner": REF}),
            (A, "p-2", {"facilityCode": "South"}),
            (A, "p-3", {"facilityCode": "North"}),
        ]
    }


def with_pumps(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The views of the file in the catalog, and nodes for them; returns what the loader was asked for."""
    asked: list[Any] = []

    def load(_client: Any, links: Any, spaces: Any, flt: Any = None, fields: Any = None) -> Any:
        asked.append(fields)
        return pump_nodes()

    monkeypatch.setattr(runner, "load_extra_links", load)
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: (PUMPS, {}))
    return asked


def stored_for_pumps() -> tuple[StoreClient, RuleCheck]:
    parsed = parse_rules([[NORTH]], {**CATALOG, **PUMPS})
    client = StoreClient()
    store_rules(client, CFG, RUN_ID, RUN_AT, parsed)  # type: ignore[arg-type]
    return client, check_of(parsed)


def test_a_shard_rebuilds_a_rule_for_a_kind_so_that_it_also_reaches_that_kinds_core_view_among_the_links(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked = with_pumps(monkeypatch)
    same = {PUMP: "equipment"}  # the file's `Pump` view stands, here, for the kind `equipment`
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: (PUMPS, same))
    by_kind = {**EQUIPMENT, "label": "E", "value": "p-1"}
    parsed = parse_rules([[by_kind]], {**CATALOG, **PUMPS}, same)
    client = StoreClient()
    store_rules(client, CFG, RUN_ID, RUN_AT, parsed)  # type: ignore[arg-type]
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 1,
        "shardCount": 2,
        "spaces": {},
        "extraSpaces": {A: FACILITIES[A]},
        "extraLinks": LINKS,
        "ruleCheck": check_of(parsed).shared(),
    }

    runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]

    link_row = next(iter(rows_of(client, "extraLink")))
    assert link_row["eligibleCount"] == 2  # `p-1` is a node of the view that the kind stands for
    assert exclusion_counts(client) == {(PUMP, "rule:E"): 1}
    assert asked  # the piece did read the nodes


def test_a_shard_counts_the_views_of_the_file_without_the_excluded_nodes(monkeypatch: pytest.MonkeyPatch) -> None:
    asked = with_pumps(monkeypatch)
    client, check = stored_for_pumps()
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 1,
        "shardCount": 2,
        "spaces": {},
        "extraSpaces": {A: FACILITIES[A]},
        "extraLinks": LINKS,
        "ruleCheck": check.shared(),
    }

    runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]

    link_row = next(iter(rows_of(client, "extraLink")))
    assert (link_row["eligibleCount"], link_row["issueCount"]) == (1, 1)  # only the south pump counts
    assert exclusion_counts(client) == {(PUMP, "rule:North"): 2}
    assert asked == [{PUMP: frozenset({"facilityCode"})}]  # the loader was asked for what the rule needs


def test_a_batch_of_a_view_of_the_file_counts_it_without_the_excluded_nodes(monkeypatch: pytest.MonkeyPatch) -> None:
    with_pumps(monkeypatch)
    client, check = stored_for_pumps()
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 3,
        "shardCount": 4,
        "space": A,
        "facility": FACILITIES[A],
        "kinds": [],
        "leaves": [],
        "views": [[MODEL, "Pump"]],
        "extraLinks": LINKS,
        "ruleCheck": check.shared(),
    }

    runner.compute_batch(client, CFG, payload)  # type: ignore[arg-type]

    rows = [item for item in records(client) if props(item)["rowKind"] == "exclusion"]  # type: ignore[arg-type]
    assert [(props(item)["dimensionId"], props(item)["excludedCount"]) for item in rows] == [(PUMP, 2)]
    assert all(item["externalId"].endswith("|p3") for item in rows)


def test_a_shard_with_rules_only_for_the_core_kinds_loads_the_views_of_the_file_as_it_always_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        runner, "load_extra_links", lambda _client, _links, spaces: calls.append(spaces) or pump_nodes()
    )
    client, check, _parsed = stored(EQUIPMENT)
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 1,
        "shardCount": 2,
        "spaces": {},
        "extraSpaces": {A: FACILITIES[A]},
        "extraLinks": LINKS,
        "ruleCheck": check.shared(),
    }

    runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]

    assert len(calls) == 1  # a loader that takes no `fields` was enough
    assert not exclusion_counts(client)


def test_a_piece_whose_rules_are_only_for_views_of_the_file_reads_the_core_kinds_as_it_always_did(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with_pumps(monkeypatch)
    loads: list[tuple[Any, ...]] = []
    monkeypatch.setattr(
        runner,
        "load_shard",
        lambda _client, spaces: loads.append((spaces,)) or data_of(spaces),  # no `fields`
    )
    client, check = stored_for_pumps()
    payload = {
        "runId": RUN_ID,
        "runTimestamp": RUN_TS,
        "shard": 0,
        "shardCount": 2,
        "spaces": {A: FACILITIES[A]},
        "extraSpaces": {A: FACILITIES[A]},
        "extraLinks": LINKS,
        "ruleCheck": check.shared(),
    }

    runner.compute_shard(client, CFG, payload)  # type: ignore[arg-type]

    assert len(loads) == 1
    assert exclusion_counts(client)[(PUMP, "rule:North")] == 2  # the file's view is still counted with the rule
