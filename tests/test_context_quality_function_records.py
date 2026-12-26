"""What the Context Quality metrics function writes must fit the module's containers.

The function's own tests check what it computes. These check the other side: the records it produces are valid for the
containers this module deploys, and every run ends with its complete marker.
"""

import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from tests.context_quality_module import CONTAINERS, DEFAULTS, properties_fit_container

FUNCTION_DIR = (
    Path(__file__).resolve().parents[1]
    / "modules"
    / "dashboards"
    / "context_quality"
    / "functions"
    / "fn_context_quality_metrics"
)
# the function's code, and the sample dataset its own tests use (`parity_dataset`)
sys.path.insert(0, str(FUNCTION_DIR))
sys.path.insert(0, str(FUNCTION_DIR / "tests"))

from cq import locations, rule_run, runner
from cq.config import DEFAULT_CONFIG, build_config, require_resources
from cq.metrics import compute
from parity_dataset import build_dataset

CONTAINER_KEY_BY_NAME = {name: key for key, name in CONTAINERS.items()}
ROW_KINDS = {
    "run",
    "aggregate",
    "exclusion",
    "drilldown",
    "classification",
    "extraLink",
    "extraLinkGap",
    "location",
    "runPart",
}
# `exclusionRule` rows exist only when a run has exclusion rules, so a run without rules does not write them
KNOWN_ROW_KINDS = ROW_KINDS | {"exclusionRule"}
RECORD_KEY_PREFIXES = (
    "run:started",
    "run:complete",
    "agg:",
    "excl:",
    "drill:",
    "cls:",
    "xlink:",
    "xgap:",
    "loc:",
    "part:",
    "rule:",
)
RUN_STATUSES = {"started", "complete"}


class RecordingClient:
    def __init__(self) -> None:
        self.config = type("Config", (), {"project": "test-project"})()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, json: dict[str, Any]) -> None:
        self.calls.append((url, json))


def write_a_run(
    monkeypatch: pytest.MonkeyPatch, overrides: dict[str, Any] | None = None
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    def compute_run(_client: Any, cfg: Any, rules: Any = None, _fields: Any = None) -> tuple[Any, dict[str, Any]]:
        data, latest, now = build_dataset()
        return data, compute(data, cfg, latest, now=now, rules=rules)

    def load_extra_links(_client: Any, _links: Any) -> dict[tuple[str, str], list[Any]]:
        return {
            ("cdf_cdm:CogniteCore:v1", "CogniteAsset"): [
                (space, "a1", {}) for space in build_dataset()[0]["facility_spaces"]
            ]
        }

    def list_locations(_client: Any) -> list[dict[str, Any]]:
        first = next(iter(build_dataset()[0]["facility_spaces"]))
        return [{"id": 1, "externalId": "site", "name": "Site", "instanceSpaces": [first]}]

    monkeypatch.setattr(runner, "compute_run", compute_run)
    monkeypatch.setattr(runner, "load_extra_links", load_extra_links)
    monkeypatch.setattr(runner, "validate_extra_links", lambda *_a, **_k: {})
    monkeypatch.setattr(locations, "list_locations", list_locations)
    client = RecordingClient()
    cfg = build_config(
        {
            "stream": DEFAULTS["metricsStreamExternalId"],
            "schemaSpace": DEFAULTS["metricsSchemaSpace"],
            "instanceSpace": DEFAULTS["metricsInstanceSpace"],
            **(overrides or {}),
        }
    )
    runner.compute_metrics(
        client,  # type: ignore[arg-type]
        cfg,
        {"extraLinks": [{"model": "cdf_cdm:CogniteCore:v1", "links": ["CogniteAsset.type"]}]},
    )
    return [item for _, body in client.calls for item in body["items"]], {"urls": {url for url, _ in client.calls}}


class ReadingClient(RecordingClient):
    """Answers the Records filter with the `runPart` records written so far, as the stream does."""

    def post(self, url: str, json: dict[str, Any]) -> Any:  # type: ignore[override]
        if not url.endswith("/records/filter"):
            return super().post(url, json)
        schema, container = DEFAULTS["metricsSchemaSpace"], CONTAINERS["relationship"]
        items = [
            {"properties": {schema: {container: item["sources"][0]["properties"]}}}
            for _, body in self.calls
            for item in body["items"]
            if item["sources"][0]["properties"]["rowKind"] == "runPart"
        ]
        return type("Response", (), {"json": lambda _self: {"items": items}})()


def write_a_fanned_out_run(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """One shard per facility space of the parity dataset, then finalize, as the workflow's dynamic task does."""
    facilities = dict(build_dataset()[0]["facility_spaces"])

    def load_shard(_client: Any, spaces: dict[str, str]) -> dict[str, Any]:
        data = build_dataset()[0]
        for key in (
            "assets",
            "equipment",
            "timeseries",
            "files",
            "objects3d",
            "work_orders",
            "notifications",
            "annotations",
        ):
            data[key] = [entity for entity in data[key] if entity["space"] in spaces]
        data["facility_spaces"] = dict(spaces)
        return data

    def load_extra_links(_client: Any, _links: Any, spaces: list[str]) -> dict[tuple[str, str], list[Any]]:
        return {("cdf_cdm:CogniteCore:v1", "CogniteAsset"): [(space, "a1", {}) for space in spaces]}

    monkeypatch.setattr(runner, "load_shard", load_shard)
    monkeypatch.setattr(runner, "load_extra_links", load_extra_links)
    monkeypatch.setattr(runner, "validate_extra_links", lambda *_a, **_k: {})
    monkeypatch.setattr(runner, "latest_datapoints", lambda _client, _data: build_dataset()[1])
    client = ReadingClient()
    cfg = build_config(
        {
            "stream": DEFAULTS["metricsStreamExternalId"],
            "schemaSpace": DEFAULTS["metricsSchemaSpace"],
            "instanceSpace": DEFAULTS["metricsInstanceSpace"],
        }
    )
    run = {"runId": "run-20261013T053425-c2326a", "runTimestamp": "2026-10-13T05:34:25.000Z"}
    runner.writer.ingest(
        client,
        cfg,
        "relationshipContainer",
        run["runId"],
        runner._parse_iso(run["runTimestamp"]),
        [("run:started", {"rowKind": "run", "status": "started"})],
    )  # type: ignore[arg-type]
    site = {"id": 1, "externalId": "site", "name": "Site", "instanceSpaces": [next(iter(facilities))]}
    supported, _ = locations.resolve([site], facilities)
    runner.writer.ingest(
        client,
        cfg,
        "relationshipContainer",
        run["runId"],
        runner._parse_iso(run["runTimestamp"]),
        [*runner.writer.location_rows(supported), runner.writer.run_part_row(None, "plan", None, len(supported))],
    )  # type: ignore[arg-type]
    for shard, (space, name) in enumerate(facilities.items()):
        payload = {
            **run,
            "shard": shard,
            "shardCount": len(facilities),
            "spaces": {space: name},
            "extraSpaces": {space: name},
            "extraLinks": [{"model": "cdf_cdm:CogniteCore:v1", "links": ["CogniteAsset.type"]}],
        }
        runner.compute_shard(client, cfg, payload)  # type: ignore[arg-type]
    runner.finalize(client, cfg, {**run, "shardCount": len(facilities)})  # type: ignore[arg-type]
    return [item for _, body in client.calls for item in body["items"]]


def test_a_fanned_out_run_writes_records_that_fit_the_containers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    items = write_a_fanned_out_run(monkeypatch)

    for item in items:
        source = item["sources"][0]
        properties = source["properties"]
        assert properties["rowKind"] in KNOWN_ROW_KINDS
        assert properties_fit_container(properties, CONTAINER_KEY_BY_NAME[source["source"]["externalId"]]) == []
        assert item["externalId"].split(":", 1)[1].startswith(RECORD_KEY_PREFIXES)


def test_a_fanned_out_run_writes_every_row_kind_and_completes_last(monkeypatch: pytest.MonkeyPatch) -> None:
    items = write_a_fanned_out_run(monkeypatch)
    kinds = [item["sources"][0]["properties"]["rowKind"] for item in items]

    assert set(kinds) == ROW_KINDS
    assert kinds.count("runPart") == 3  # the plan and two shards
    assert items[-1]["externalId"].endswith(":run:complete")
    assert items[-1]["sources"][0]["properties"]["rowsWritten"] == len(items) - 5  # started, complete, three parts


def write_a_batch(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """One batch that counts the equipment and the configured assets of a space, as a dynamic task's call does."""
    from cq.cross import full_cross

    space = next(iter(build_dataset()[0]["facility_spaces"]))

    def load_batch(_client: Any, space_: str, facility: str, kinds: frozenset[str], flt: Any = None) -> dict[str, Any]:
        data = build_dataset()[0]
        for key in (
            "assets",
            "equipment",
            "timeseries",
            "files",
            "objects3d",
            "work_orders",
            "notifications",
            "annotations",
        ):
            data[key] = [e for e in data[key] if key in kinds and e["space"] == space_]
        data["facility_spaces"] = {space_: facility}
        return data

    def load_extra_links(
        _client: Any, _links: Any, spaces: list[str], flt: Any = None
    ) -> dict[tuple[str, str], list[Any]]:
        return {("cdf_cdm:CogniteCore:v1", "CogniteAsset"): [(spaces[0], "a1", {})]}

    monkeypatch.setattr(runner, "load_batch", load_batch)
    monkeypatch.setattr(runner, "fetch_cross", lambda *_a, **_k: full_cross(build_dataset()[0]))
    monkeypatch.setattr(runner, "load_extra_links", load_extra_links)
    monkeypatch.setattr(runner, "validate_extra_links", lambda *_a, **_k: {})
    monkeypatch.setattr(runner, "latest_datapoints", lambda _client, _data: build_dataset()[1])
    client = RecordingClient()
    cfg = build_config(
        {
            "stream": DEFAULTS["metricsStreamExternalId"],
            "schemaSpace": DEFAULTS["metricsSchemaSpace"],
            "instanceSpace": DEFAULTS["metricsInstanceSpace"],
        }
    )
    payload = {
        "runId": "run-20261013T053425-c2326a",
        "runTimestamp": "2026-10-13T05:34:25.000Z",
        "shard": 2,
        "shardCount": 3,
        "space": space,
        "facility": space,
        "kinds": ["equipment"],
        "views": [["cdf_cdm:CogniteCore:v1", "CogniteAsset"]],
        "extraLinks": [{"model": "cdf_cdm:CogniteCore:v1", "links": ["CogniteAsset.type"]}],
    }
    runner.compute_batch(client, cfg, payload)  # type: ignore[arg-type]
    return [item for _, body in client.calls for item in body["items"]]


def test_a_batch_writes_records_that_fit_the_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    items = write_a_batch(monkeypatch)

    assert {item["sources"][0]["properties"]["rowKind"] for item in items} >= {"aggregate", "extraLink", "runPart"}
    for item in items:
        source = item["sources"][0]
        properties = source["properties"]
        assert properties_fit_container(properties, CONTAINER_KEY_BY_NAME[source["source"]["externalId"]]) == []
        assert item["externalId"].split(":", 1)[1].startswith(RECORD_KEY_PREFIXES)


def test_the_function_writes_every_row_kind_of_a_single_call_run(monkeypatch: pytest.MonkeyPatch) -> None:
    items, _ = write_a_run(monkeypatch)

    # `runPart` records exist only in a fanned-out run (see below)
    assert {item["sources"][0]["properties"]["rowKind"] for item in items} == ROW_KINDS - {"runPart"}


def test_the_function_has_no_default_resource_and_a_deployment_names_its_own() -> None:
    """A deployment names its own stream and spaces in the task's config."""
    assert [DEFAULT_CONFIG[key] for key in ("stream", "schemaSpace", "instanceSpace")] == ["", "", ""]  # type: ignore[literal-required]
    named = build_config(
        {
            "stream": DEFAULTS["metricsStreamExternalId"],
            "schemaSpace": DEFAULTS["metricsSchemaSpace"],
            "instanceSpace": DEFAULTS["metricsInstanceSpace"],
        }
    )
    require_resources(named, writes=True)


def test_the_function_writes_to_the_containers_of_this_module() -> None:
    assert DEFAULT_CONFIG["relationshipContainer"] == CONTAINERS["relationship"]


def test_every_record_fits_the_container_it_is_written_to(monkeypatch: pytest.MonkeyPatch) -> None:
    items, _ = write_a_run(monkeypatch)

    assert items
    for item in items:
        source = item["sources"][0]["source"]
        assert source["space"] == DEFAULTS["metricsSchemaSpace"]
        problems = properties_fit_container(
            item["sources"][0]["properties"], CONTAINER_KEY_BY_NAME[source["externalId"]]
        )
        assert problems == [], item["externalId"]
        assert item["space"] == DEFAULTS["metricsInstanceSpace"]


def test_every_record_is_of_a_known_row_kind_and_in_the_container_that_kind_belongs_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    items, _ = write_a_run(monkeypatch)

    for item in items:
        properties = item["sources"][0]["properties"]
        assert properties["rowKind"] in KNOWN_ROW_KINDS, item["externalId"]
        assert item["sources"][0]["source"]["externalId"] == CONTAINERS["relationship"], item["externalId"]


def test_the_run_is_only_readable_once_the_complete_marker_exists(monkeypatch: pytest.MonkeyPatch) -> None:
    items, _ = write_a_run(monkeypatch)
    statuses = [
        (index, item["sources"][0]["properties"]["status"])
        for index, item in enumerate(items)
        if item["sources"][0]["properties"]["rowKind"] == "run"
    ]

    assert [status for _, status in statuses] == ["started", "complete"]
    assert statuses[-1][0] == len(items) - 1
    assert {status for _, status in statuses} <= RUN_STATUSES


def test_record_keys_start_with_a_known_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    items, _ = write_a_run(monkeypatch)

    for item in items:
        row_key = item["externalId"].split(":", 1)[1]
        assert row_key.startswith(RECORD_KEY_PREFIXES), row_key


def test_not_applicable_rows_and_run_warnings_fit_the_existing_container_without_a_schema_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    items, _ = write_a_run(monkeypatch, {"tieringEnabled": True, "tierByTypeCode": {}})

    not_applicable = [i for i in items if i["sources"][0]["properties"].get("notApplicable") is True]
    marker = items[-1]["sources"][0]["properties"]
    assert not_applicable
    for item in items:
        source = item["sources"][0]
        assert (
            properties_fit_container(source["properties"], CONTAINER_KEY_BY_NAME[source["source"]["externalId"]]) == []
        )
    for item in not_applicable:
        properties = item["sources"][0]["properties"]
        assert properties["rowKind"] == "aggregate"
        assert properties["eligibleCount"] == 0
    assert isinstance(marker["warnings"], str) and marker["warnings"].startswith("[")
    assert marker["rowsWritten"] == len([i for i in items if i["sources"][0]["properties"]["rowKind"] != "run"])


def test_exclusion_rule_rows_fit_the_container() -> None:
    applied = runner.writer.ExclusionRuleRecord(
        0, "applied", {"label": "Test assets", "appliesTo": "assets", "field": "externalId", "value": "TEST_"}
    )
    skipped = runner.writer.ExclusionRuleRecord(
        1, "skipped", {"label": "Spare parts", "field": "descripton"}, "field-not-found", "no such field"
    )
    cfg = build_config(
        {
            "stream": DEFAULTS["metricsStreamExternalId"],
            "schemaSpace": DEFAULTS["metricsSchemaSpace"],
            "instanceSpace": DEFAULTS["metricsInstanceSpace"],
        }
    )
    client = RecordingClient()

    runner.writer.ingest(
        client,  # type: ignore[arg-type]
        cfg,
        "relationshipContainer",
        "run-20261013T053425-c2326a",
        datetime(2026, 10, 13, 5, 34, 25, tzinfo=UTC),
        runner.writer.exclusion_rule_rows([applied, skipped]),
    )

    items = [item for _, body in client.calls for item in body["items"]]
    assert len(items) == 2
    for item in items:
        properties = item["sources"][0]["properties"]
        assert properties["rowKind"] == "exclusionRule"
        assert properties_fit_container(properties, "relationship") == []
        assert item["externalId"].split(":", 1)[1].startswith("rule:")


def test_a_run_with_exclusion_rules_writes_records_that_fit_the_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(rule_run, "core_catalog", lambda _client: {"equipment": {}, "files": {}})
    monkeypatch.setattr(rule_run, "link_views", lambda _client, _links: ({}, {}))  # the run has links: no model to read
    rules = [
        {
            "label": "Old equipment",
            "appliesTo": "equipment",
            "field": "externalId",
            "operator": "startsWith",
            "value": "e-1",
        },
        {"label": "Typo", "appliesTo": "files", "field": "nope", "operator": "equals", "value": "x"},
    ]

    items, _ = write_a_run(monkeypatch, {"exclusionRules": rules})

    assert len(items) > 2
    kinds = [item["sources"][0]["properties"]["rowKind"] for item in items]
    assert kinds.count("exclusionRule") == 2  # one per rule, applied or skipped
    for item in items:
        properties = item["sources"][0]["properties"]
        assert properties["rowKind"] in KNOWN_ROW_KINDS
        assert properties_fit_container(properties, "relationship") == [], item["externalId"]
        assert item["externalId"].split(":", 1)[1].startswith(RECORD_KEY_PREFIXES)
    categories = {
        item["sources"][0]["properties"].get("exclusionCategory")
        for item in items
        if item["sources"][0]["properties"]["rowKind"] == "exclusion"
    }
    assert "rule:Old equipment" in categories
