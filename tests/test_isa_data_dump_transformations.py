"""ISA sample-data transformations write only the properties they own."""

import re
from pathlib import Path

import pytest

TRANSFORMATIONS = (
    Path(__file__).resolve().parents[1] / "modules" / "sourcesystem" / "cdf_isa_data_dump" / "transformations"
)
OUTPUT_ALIAS = re.compile(r"\bAS\s+(\w+)\s*,?\s*$", re.IGNORECASE | re.MULTILINE)


def output_columns(name: str) -> set[str]:
    """Return the column aliases of the final top-level SELECT in a transformation's SQL."""
    sql = (TRANSFORMATIONS / f"{name}.Transformation.sql").read_text(encoding="utf-8")
    final_select = sql[sql.rindex("\nSELECT") :]
    return set(OUTPUT_ALIAS.findall(final_select))


@pytest.mark.parametrize(
    ("name", "owned"),
    [
        # Overlays also re-emit non-nullable container keys (workOrderId / workOrderNumber /
        # equipmentModuleId); DMS requires them on every instances upsert to those views.
        (
            "tr_isa_all_to_work_order_timeseries",
            {"externalId", "workOrderId", "workOrderNumber", "timeSeries"},
        ),
        (
            "tr_isa_all_to_equipment_module_equipment",
            {"externalId", "equipmentModuleId", "equipment"},
        ),
        ("tr_isa_all_to_isa_asset_control_module", {"externalId", "parent"}),
    ],
)
def test_overlay_writes_only_its_own_properties(name: str, owned: set[str]) -> None:
    assert output_columns(name) == owned


@pytest.mark.parametrize(
    ("name", "unsourced"),
    [
        ("tr_isa_all_to_batch", {"scheduledStartTime", "scheduledEndTime"}),
        ("tr_isa_all_to_procedure", {"startTime", "endTime", "scheduledStartTime", "scheduledEndTime"}),
    ],
)
def test_transformation_does_not_write_properties_without_source_data(name: str, unsourced: set[str]) -> None:
    assert output_columns(name) & unsourced == set()


@pytest.mark.parametrize(
    "name", ["tr_isa_all_to_isa_asset", "tr_isa_all_to_control_module", "tr_isa_all_to_work_order"]
)
def test_single_writer_transformation_writes_nulls(name: str) -> None:
    config = (TRANSFORMATIONS / f"{name}.Transformation.yaml").read_text(encoding="utf-8")

    assert re.search(r"^ignoreNullFields: false\s*$", config, re.MULTILINE)
