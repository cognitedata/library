"""Reverse relations in the CFIHOS domain model must resolve through its own views."""

from pathlib import Path

import pytest
from cognite.client.data_classes.data_modeling import DataModelApply, MappedPropertyApply, ViewApply, ViewId
from cognite.client.data_classes.data_modeling.views import (
    MultiReverseDirectRelationApply,
    ReverseDirectRelationApply,
    ViewPropertyApply,
)

MODEL_DIR = Path(__file__).resolve().parents[1] / "modules/datamodels/cfihos_oil_and_gas_extension/data_modeling"


@pytest.mark.parametrize(
    ("name", "source", "identifier"),
    [
        ("children", "Tag", "parent"),
        ("files", "Files", "assets"),
        ("equipment", "Equipment", "asset"),
        ("timeSeries", "TimeSeriesData", "assets"),
        ("activities", "WorkOrder", "assets"),
    ],
)
def test_tag_overrides_asset_reverse_relations(name: str, source: str, identifier: str) -> None:
    tag = ViewApply.load((MODEL_DIR / "views/Tag.View.yaml").read_text(encoding="utf-8"))
    relation = (tag.properties or {}).get(name)
    assert isinstance(relation, MultiReverseDirectRelationApply), f"Missing Tag.{name} reverse override"
    assert relation.source == ViewId(tag.space, source, tag.version)
    assert relation.through.property == identifier


def test_reverse_relations_pair_with_local_forward_properties() -> None:
    model = DataModelApply.load((MODEL_DIR / "enterprise.DataModel.yaml").read_text(encoding="utf-8"))
    views = [
        ViewApply.load(path.read_text(encoding="utf-8"))
        for path in sorted((MODEL_DIR / "views").glob("*.View.yaml"))
        if path.name != "AlarmRecord.View.yaml"  # Record views belong to a stream, not the graph model.
    ]
    by_id = {view.as_id(): view for view in views}
    assert len(by_id) == len(views), "Duplicate enterprise view ID"
    assert model.views
    assert all(isinstance(ref, ViewId) for ref in model.views), "Expected view references, not inline definitions"
    assert len(set(model.views)) == len(model.views), "Duplicate data model view reference"
    assert set(by_id) == {ref for ref in model.views if isinstance(ref, ViewId) and ref.space == model.space}

    for host, view in by_id.items():
        assert host.version == model.version
        for name, relation in (view.properties or {}).items():
            context = f"{host.external_id}.{name}"
            assert isinstance(relation, ViewPropertyApply), f"Unknown property type for {context}"
            if not isinstance(relation, ReverseDirectRelationApply):
                continue
            assert relation.source == relation.through.source, context
            assert relation.source in by_id, context
            forward = (by_id[relation.source].properties or {}).get(relation.through.property)
            assert isinstance(forward, MappedPropertyApply), context
            assert forward.source == host, context
