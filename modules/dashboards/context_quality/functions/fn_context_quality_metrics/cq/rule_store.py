"""The exclusion rules of a run that is split into pieces: stored once by the plan, read back by every piece.

The rules cannot travel in the tasks: the plan puts one shared block into every shard task, so rules in it would be
paid for once per shard (and the tasks must fit in what a task may output). The plan writes them as `exclusionRule`
rows instead. A task carries only how many rules apply and a short hash of them (RuleCheck), and a piece reads the
rows by run, rebuilds the rules from them, and refuses to count unless it has exactly the rules the plan decided:
a stream that has not caught up would otherwise let a piece count with fewer rules, with no error, and the pieces
would disagree. A run with no rules that apply has no check and nothing is read.
"""

import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from cognite.client import CogniteClient

from cq import writer
from cq.exclusion_rules import ParsedRules, parse_rules
from cq.extra_links import parse_extra_links
from cq.rule_run import build_catalog, rule_records
from cq.run_rows import read_run_rows
from cq.types import RunConfig

# How long a piece waits for the stream to show the rules, reading again every few seconds. A task that gives up fails,
# and the workflow runs it once more.
RULE_WAIT_SECONDS = 30.0
RULE_POLL_SECONDS = 2.0


class RuleMismatchError(RuntimeError):
    """A piece cannot see the rules the plan decided, and must not count: it would use other rules than the rest."""


@dataclass(frozen=True)
class RuleCheck:
    """What the plan decided: how many rules apply, a hash of them, and how many rows were written in all."""

    count: int
    digest: str
    rows: int = 0  # every rule's row, applied or skipped; only `finalize` needs it

    def shared(self) -> dict[str, object]:
        """The few bytes that go in every task."""
        return {"count": self.count, "digest": self.digest}

    def part(self) -> dict[str, object]:
        """What the plan's own part record keeps for `finalize`."""
        return {**self.shared(), "rows": self.rows}

    @staticmethod
    def from_mapping(raw: object) -> "RuleCheck | None":
        if not isinstance(raw, Mapping):
            return None
        count, digest, rows = raw.get("count"), raw.get("digest"), raw.get("rows", 0)
        if isinstance(count, int) and isinstance(digest, str) and isinstance(rows, int):
            return RuleCheck(count, digest, rows)
        return None


def check_of(rules: ParsedRules) -> RuleCheck:
    return RuleCheck(rules.count, rules.digest, rules.count + len(rules.skipped))


def store_rules(client: CogniteClient, cfg: RunConfig, run_id: str, run_ts: datetime, rules: ParsedRules) -> int:
    """Writes one row per rule of the run, applied or skipped. -> how many rows."""
    rows = writer.exclusion_rule_rows(rule_records(rules))
    return writer.ingest(client, cfg, "relationshipContainer", run_id, run_ts, rows)


def rules_for_piece(
    client: CogniteClient, cfg: RunConfig, payload: Mapping[str, object], run_ts: datetime
) -> ParsedRules | None:
    """The rules a piece of a run counts with, read back from the stream, or None when the run has no rules that apply.

    Raises:
        RuleMismatchError: The task has a check that cannot be read, or, after the wait, the stream shows fewer rules
            than the plan decided, or rules that do not match its hash.
    """
    raw = payload.get("ruleCheck")
    if raw is None:
        return None  # the plan found no rule that applies
    check = RuleCheck.from_mapping(raw)
    if check is None:  # a check that is there but unreadable must not be read as "no rules"
        raise RuleMismatchError(
            f"The check of the rules in this task cannot be read: {raw!r}. This piece did not count."
        )
    run_id = payload["runId"]
    deadline = time.monotonic() + RULE_WAIT_SECONDS
    while True:
        applied = [entry for _position, status, entry in _stored(client, cfg, run_id, run_ts) if status == "applied"]
        if len(applied) >= check.count:
            break
        if time.monotonic() >= deadline:
            raise RuleMismatchError(
                f"The plan decided {check.count} rules for this run, "
                f"and {len(applied)} could be read from the stream. "
                "This piece did not count, so that it never counts with other rules than the rest."
            )
        time.sleep(RULE_POLL_SECONDS)
    catalog, same = build_catalog(client, [applied], lambda: parse_extra_links(payload.get("extraLinks")))
    rules = parse_rules([applied], catalog, same)
    if (rules.count, rules.digest) != (check.count, check.digest):
        raise RuleMismatchError(
            f"The rules this piece read ({rules.count}, hash {rules.digest}) are not those of the plan "
            f"({check.count}, hash {check.digest}). This piece did not count."
        )
    return rules


def verify_stored(client: CogniteClient, cfg: RunConfig, run_id: str, run_ts: datetime, check: RuleCheck) -> None:
    """Raises `RuleMismatchError` unless the stream shows every row the plan wrote for the rules.

    `finalize` calls it: a run whose rule rows are missing would be complete, but could not say which rules it used.
    """
    deadline = time.monotonic() + RULE_WAIT_SECONDS
    while True:
        stored = _stored(client, cfg, run_id, run_ts)
        if len(stored) >= check.rows and sum(1 for _p, status, _e in stored if status == "applied") >= check.count:
            return
        if time.monotonic() >= deadline:
            raise RuleMismatchError(
                f"The plan wrote {check.rows} rows for the rules of this run, "
                f"and {len(stored)} could be read from the "
                "stream. The run is not completed, so it is never shown."
            )
        time.sleep(RULE_POLL_SECONDS)


def _stored(client: CogniteClient, cfg: RunConfig, run_id: str, run_ts: datetime) -> list[tuple[int, str, object]]:
    """The rule rows of a run as (position, status, the rule as written), in the order the rules were written."""
    found: list[tuple[int, str, object]] = []
    for external_id, row in read_run_rows(client, cfg, run_id, run_ts, "exclusionRule"):
        try:
            position = int(external_id.rsplit(":", 1)[1])
            definition = json.loads(row["ruleDefinition"])
        except (IndexError, ValueError, KeyError, TypeError):
            continue  # not a row of ours: it counts as missing
        if isinstance(definition, dict):
            found.append((position, str(definition.get("status")), definition.get("rule")))
    return sorted(found, key=lambda row: row[0])
