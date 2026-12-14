import type { ImportConfirmState } from "@/Blueprint/hooks/useRuleLibraryViewModel";
import type { MatchedRow } from "@/Blueprint/utils/parseRulesSpreadsheet";
import type { CogniteTimeSeriesInstance } from "@/utils/cdf/cdm-types";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { Mock } from "vitest";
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

function renderModal(
  overrides: Partial<ImportConfirmState> = {},
  handlers?: {
    onConfirm?: Mock<
      (
        overrides: Map<number, CogniteTimeSeriesInstance>,
        removals: Map<number, Set<string>>
      ) => void
    >;
    onCancel?: Mock<() => void>;
  }
) {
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
      ...overrides.parsed,
    },
    matched,
    allTimeseries: overrides.allTimeseries ?? [],
    tsView: overrides.tsView ?? {
      space: "cdf_cdm",
      externalId: "CogniteTimeSeries",
      version: "v1",
    },
    sourceFileBaseName: overrides.sourceFileBaseName ?? "rules-import",
  };

  const onConfirm =
    handlers?.onConfirm ??
    vi.fn<
      (
        overrides: Map<number, CogniteTimeSeriesInstance>,
        removals: Map<number, Set<string>>
      ) => void
    >();
  const onCancel = handlers?.onCancel ?? vi.fn<() => void>();

  render(
    <ImportConfirmModal state={state} onConfirm={onConfirm} onCancel={onCancel} loading={false} />
  );

  return { onConfirm, onCancel, state };
}

describe("ImportConfirmModal", () => {
  afterEach(() => {
    cleanup();
  });

  it("calls onCancel when Cancel is clicked", async () => {
    const user = userEvent.setup();
    const { onCancel } = renderModal();

    await user.click(screen.getByRole("button", { name: "Cancel" }));

    expect(onCancel).toHaveBeenCalledTimes(1);
  });

  it("calls onConfirm with override and removal maps when confirmed", async () => {
    const user = userEvent.setup();
    const { onConfirm } = renderModal();

    await user.click(screen.getByRole("button", { name: /Confirm & Import/i }));

    expect(onConfirm).toHaveBeenCalledTimes(1);
    const [overrides, removals] = onConfirm.mock.calls[0]!;
    expect(overrides).toBeInstanceOf(Map);
    expect(removals).toBeInstanceOf(Map);
    expect(overrides.size).toBe(0);
    expect(removals.size).toBe(0);
  });

  it("shows timeseries search for unmatched rows", () => {
    const unmatchedRow = baseMatchedRow({
      matchedTs: null,
      matchAmbiguous: false,
      matchedTsCandidates: [],
    });
    renderModal({ matched: [unmatchedRow] });

    expect(screen.getByPlaceholderText("Search timeseries…")).toBeInTheDocument();
    expect(screen.getByText("⚠ no match")).toBeInTheDocument();
  });

  it("renders ambiguous candidates and allows removal", async () => {
    const user = userEvent.setup();
    const candidateA = { externalId: "ts-a", name: "Tag A" } as CogniteTimeSeriesInstance;
    const candidateB = { externalId: "ts-b", name: "Tag B" } as CogniteTimeSeriesInstance;
    const ambiguousRow = baseMatchedRow({
      matchAmbiguous: true,
      matchedTs: candidateA,
      matchedTsCandidates: [candidateA, candidateB],
    });
    renderModal({ matched: [ambiguousRow] });

    expect(screen.getByText("Tag A")).toBeInTheDocument();
    expect(screen.getByText("Tag B")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Unlink timeseries Tag A/i }));
    expect(screen.queryByText("Tag A")).not.toBeInTheDocument();
    expect(screen.getByText("Tag B")).toBeInTheDocument();
  });

  it("toggles schema overview section", async () => {
    const user = userEvent.setup();
    renderModal();

    expect(screen.getByText("Schema Overview")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Schema Overview/i }));
    expect(screen.queryByText("Display Label")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: /Schema Overview/i }));
    expect(screen.getByText("Display Label")).toBeInTheDocument();
  });

  it("supports manual timeseries override selection", async () => {
    const user = userEvent.setup();
    const allTimeseries = [
      { externalId: "manual-ts", name: "Manual Tag" },
    ] as CogniteTimeSeriesInstance[];
    const unmatchedRow = baseMatchedRow({
      matchedTs: null,
      matchAmbiguous: false,
      matchedTsCandidates: [],
    });
    const { onConfirm } = renderModal({ matched: [unmatchedRow], allTimeseries });

    const input = screen.getByPlaceholderText("Search timeseries…");
    await user.click(input);
    await user.click(screen.getByRole("button", { name: /Manual Tag/i }));

    expect(screen.getByText(/Manual Tag/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: /Confirm & Import/i }));
    const [overrides] = onConfirm.mock.calls[0]!;
    expect(overrides.get(0)?.externalId).toBe("manual-ts");
  });

  it("renders range-schema row details", () => {
    renderModal({
      matched: [
        baseMatchedRow({
          rowType: "range",
          minValue: 10,
          maxValue: 90,
        }),
      ],
      parsed: {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "range-schema",
      },
    });
    expect(screen.getByText(/10\s*–\s*90|10.*90/)).toBeInTheDocument();
  });

  it("renders legacy-schema min row", () => {
    renderModal({
      matched: [
        baseMatchedRow({
          rowType: "min",
          minValue: 5,
          maxValue: undefined,
          value: 5,
        }),
      ],
      parsed: {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "legacy-schema",
      },
    });
    expect(screen.getByText(/Confirm & Import/i)).toBeInTheDocument();
  });

  it("shows busy state while loading", () => {
    const state = {
      parsed: {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "range-schema" as const,
      },
      matched: [baseMatchedRow()],
      allTimeseries: [],
      tsView: { space: "s", externalId: "TS", version: "v1" },
      sourceFileBaseName: "rules",
    };
    render(<ImportConfirmModal state={state} onConfirm={vi.fn()} onCancel={vi.fn()} loading />);
    expect(screen.getByRole("button", { name: /Confirm & Import/i })).toHaveAttribute(
      "aria-busy",
      "true"
    );
  });

  it("renders empty matched list with zero rules to create", () => {
    renderModal({
      matched: [],
      parsed: {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "range-schema",
      },
    });

    expect(screen.getByText("Rules to be created (0)")).toBeInTheDocument();
    expect(screen.getByText(/0 timeseries matched/i)).toBeInTheDocument();
  });

  it("renders matched row without a linked timeseries", () => {
    renderModal({
      matched: [
        baseMatchedRow({
          matchedTs: null,
          matchAmbiguous: false,
          matchedTsCandidates: [],
        }),
      ],
    });

    expect(screen.getByText("⚠ no match")).toBeInTheDocument();
    expect(screen.getByPlaceholderText("Search timeseries…")).toBeInTheDocument();
  });

  it("renders legacy min/max columns when range values are absent", () => {
    renderModal({
      matched: [
        baseMatchedRow({
          minValue: undefined,
          maxValue: undefined,
          value: 42,
          minOrMax: "Max",
        }),
      ],
      parsed: {
        rows: [],
        byCogniteTimeSeriesInstance: new Map(),
        byAsset: new Map(),
        warnings: [],
        schema: "legacy-schema",
      },
    });

    expect(screen.getByText(/42/)).toBeInTheDocument();
  });

  it("closes tag search on Escape and outside click", async () => {
    const user = userEvent.setup();
    renderModal({
      matched: [
        baseMatchedRow({
          matchedTs: null,
          matchAmbiguous: false,
          matchedTsCandidates: [],
        }),
      ],
      allTimeseries: [{ externalId: "ts-1", name: "Temperature", space: "cdf_cdm" } as never],
    });

    const input = screen.getByPlaceholderText("Search timeseries…");
    await user.click(input);
    expect(screen.getByRole("button", { name: /Temperature/i })).toBeInTheDocument();

    fireEvent.keyDown(input, { key: "Escape" });
    expect(screen.queryByRole("button", { name: /Temperature/i })).not.toBeInTheDocument();

    await user.click(input);
    fireEvent.mouseDown(document.body);
    expect(screen.queryByRole("button", { name: /Temperature/i })).not.toBeInTheDocument();
  });

  it("clears a manual override before confirm", async () => {
    const user = userEvent.setup();
    const { onConfirm } = renderModal({
      matched: [
        baseMatchedRow({
          matchedTs: null,
          matchAmbiguous: false,
          matchedTsCandidates: [],
        }),
      ],
      allTimeseries: [{ externalId: "manual-ts", name: "Manual TS", space: "cdf_cdm" } as never],
    });

    const input = screen.getByPlaceholderText("Search timeseries…");
    await user.click(input);
    await user.click(screen.getByRole("button", { name: /Manual TS/i }));
    await user.click(screen.getByRole("button", { name: /Clear manual selection/i }));
    await user.click(screen.getByRole("button", { name: /Confirm & Import/i }));

    const [overrides] = onConfirm.mock.calls[0]!;
    expect(overrides.size).toBe(0);
  });
});
