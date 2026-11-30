"""Reading back the records of a run from the stream."""

from datetime import UTC, datetime, timedelta

from cognite.client import CogniteClient

from cq import writer
from cq.types import RowProps, RunConfig


def read_run_rows(
    client: CogniteClient, cfg: RunConfig, run_id: str, run_ts: datetime, row_kind: str
) -> list[tuple[str, RowProps]]:
    """The records of one kind (`rowKind`) that a run has written so far, each with its external id.

    A record is searchable a moment after it is written, so a caller that needs a record to be there waits and reads
    again.
    """
    container, schema = cfg["relationshipContainer"], cfg["schemaSpace"]
    url = f"/api/v1/projects/{client.config.project}/streams/{cfg['stream']}/records/filter"
    body = {
        "lastUpdatedTime": {
            "gt": writer.now_iso(run_ts - timedelta(minutes=5)),
            "lt": writer.now_iso(datetime.now(UTC) + timedelta(minutes=5)),
        },
        "sources": [{"source": {"type": "container", "space": schema, "externalId": container}}],
        "filter": {
            "and": [
                {"equals": {"property": [schema, container, "rowKind"], "value": row_kind}},
                {"equals": {"property": [schema, container, "runId"], "value": run_id}},
            ]
        },
        "limit": 1000,
    }
    items = client.post(url, json=body).json().get("items", [])
    return [
        (item.get("externalId", ""), props)
        for item in items
        if (props := item.get("properties", {}).get(schema, {}).get(container)) is not None
    ]
