import type { ImportConfirmState } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { MatchedRow } from "@/Blueprint/utils/parseRulesSpreadsheet";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { cleanup, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ImportConfirmModal } from "./ImportConfirmModal";

function baseMatchedRow(overrides: Partial<MatchedRow> = {}): MatchedRow {
  return {
    ruleId: "001",
    description: "Pressure limit",
    equipmentTag: "P-101",
    component: "Vessel",
    tagToMeasure: ["PI-101"],
    units: "psig",
    rowType: "max",
    maxValue: 100,
    reason: "Safety",
    reference: "Manual 1.2",
    singleTag: "PI-101",
    matchedTs: { externalId: "ts-1", name: "PI-101" } as CogniteTimeSeriesInstance,
    matchAmbiguous: false,
    matchedTsCandidates: [],
    ...overrides,
  };
}

function renderModal(overrides: Partial<ImportConfirmState> = {}) {
  const matched = overrides.matched ?? [baseMatchedRow()];
  const state: ImportConfirmState = {
    parsed: {
      rows: matched.map(
        ({ singleTag: _t, matchedTs: _m, matchAmbiguous: _a, matchedTsCandidates: _c, ...row }) =>
          row
      ),
      byCogniteTimeSeriesInstance: new Map(),
      byAsset: new Map(),
      warnings: [],
      schema: "range-schema",
    },
    matched,
    allTimeseries: [],
    tsView: { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    sourceFileBaseName: "rules-import",
    ...overrides,
  };
  const onConfirm = vi.fn();
  const onCancel = vi.fn();
  render(
    <ImportConfirmModal state={state} onConfirm={onConfirm} onCancel={onCancel} loading={false} />
  );
  return { onConfirm, onCancel };
}

describe("ImportConfirmModal", () => {
  afterEach(() => cleanup());

  it("calls onCancel and onConfirm with override/removal maps", async () => {
    const user = userEvent.setup();
    const { onCancel, onConfirm } = renderModal();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole("button", { name: /import/i }));
    expect(onConfirm).toHaveBeenCalledTimes(1);
    expect(onConfirm.mock.calls[0][0]).toBeInstanceOf(Map);
    expect(onConfirm.mock.calls[0][1]).toBeInstanceOf(Map);
  });
});
