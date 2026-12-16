import type { PropertyBinding, RuleBundle, RuleGroup } from "@/Blueprint/typings";
import type { ViewKinds } from "@/Blueprint/utils/rule-targeting";
import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { describe, expect, it, vi } from "vitest";
import {
  BULK_APPLY_SCOPE_REASON,
  RuleGroupScopeEditor,
  RuleGroupScopeSummary,
  SCOPE_SPACE_HINT,
} from "./RuleGroupScopeEditor";
import {
  type RuleGroupScopeDraft,
  SPECIFIC_SCOPE_EMPTY_REASON,
  type ScopeCanvasShape,
  scopeDraftFromGroup,
} from "./scope-draft";
import type { ScopeCanvas } from "./useScopeCanvas";

// The cogs stub drops tooltip content; this one shows it while the anchor is hovered.
vi.mock("@cognite/cogs.js", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  Tooltip: (await import("@/test-utils/cogs-real-stub")).Tooltip,
}));

// The real search talks to CDF; an input that picks what is typed on Enter is enough here.
vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    placeholder,
    setSelectedResource,
  }: {
    placeholder: string;
    setSelectedResource: (r: { externalId: string; name?: string }) => void;
  }) => (
    <input
      placeholder={placeholder}
      onKeyDown={(e) => {
        if (e.key === "Enter") {
          const value = (e.target as HTMLInputElement).value;
          setSelectedResource({ externalId: value, name: `${value} name` });
        }
      }}
    />
  ),
}));

const ASSET_VIEW = { space: "sp", view: "Pump", version: "v1" };
const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
const kinds: ViewKinds = new Map([
  ["sp:Pump/v1", "asset" as const],
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
]);

const group = (views: Array<typeof ASSET_VIEW>, tags?: string[]): RuleGroup =>
  ({
    id: "g",
    name: "Group",
    tags,
    rules: views.map((view, i) => ({
      id: `r${i}`,
      type: "single",
      expression: "x > 1",
      output: { fill: "red" },
      propertyBinding: [{ ...view, property: "x", extractor: "CURRENT_VALUE" } as PropertyBinding],
    })),
  }) as unknown as RuleGroup;

const shapes: ScopeCanvasShape[] = [
  { key: "chip-1", link: { kind: "timeseries", externalId: "ts-1" }, name: "Flow 1" },
  { key: "chip-2", link: { kind: "timeseries", externalId: "ts-2" }, name: "Flow 2" },
  { key: "box-1", link: { kind: "asset", externalId: "pump-1" }, name: "Pump 1" },
  { key: "free-rect" },
];

function fakeCanvas(selection: ScopeCanvasShape[] = []): ScopeCanvas {
  return { shapes, selection, showShapes: vi.fn(), usage: () => undefined };
}

function Harness({
  g,
  initial,
  canvas,
  onDraft,
  readOnlyReason,
  ruleBundles,
  kindsLoading,
  onShowOnBlueprint,
}: {
  g: RuleGroup;
  initial?: RuleGroupScopeDraft;
  canvas?: ScopeCanvas;
  onDraft?: (draft: RuleGroupScopeDraft) => void;
  readOnlyReason?: string;
  ruleBundles?: RuleBundle[];
  kindsLoading?: boolean;
  onShowOnBlueprint?: () => void;
}) {
  const [draft, setDraft] = useState(initial ?? scopeDraftFromGroup(g, { shapes }));
  return (
    <RuleGroupScopeEditor
      group={g}
      draft={draft}
      kinds={kindsLoading ? undefined : kinds}
      canvas={canvas}
      ruleBundles={ruleBundles}
      readOnlyReason={readOnlyReason}
      onShowOnBlueprint={onShowOnBlueprint}
      onChange={(next) => {
        setDraft(next);
        onDraft?.(next);
      }}
    />
  );
}

describe("RuleGroupScopeEditor", () => {
  it.each([
    [[TS_VIEW], "All time series", ["Search time series to add"]],
    [[ASSET_VIEW], "All assets", ["Search assets to add"]],
    [
      [ASSET_VIEW, TS_VIEW],
      "All assets and time series",
      ["Search assets to add", "Search time series to add"],
    ],
  ])("offers All or Specific for the group's kinds", async (views, allLabel, searches) => {
    const user = userEvent.setup();
    render(<Harness g={group(views)} canvas={fakeCanvas()} />);
    expect(screen.getByRole("radio", { name: allLabel })).toBeChecked();
    expect(screen.queryByPlaceholderText(searches[0]!)).not.toBeInTheDocument();
    expect(screen.getByText(SCOPE_SPACE_HINT)).toBeInTheDocument();

    await user.click(screen.getByRole("radio", { name: "Specific" }));
    expect(screen.getByText(SPECIFIC_SCOPE_EMPTY_REASON)).toBeInTheDocument();
    for (const placeholder of searches) {
      expect(screen.getByPlaceholderText(placeholder)).toBeInTheDocument();
    }
  });

  it("adds a resource by search and removes it again", async () => {
    const user = userEvent.setup();
    const onDraft = vi.fn();
    render(<Harness g={group([TS_VIEW])} canvas={fakeCanvas()} onDraft={onDraft} />);
    await user.click(screen.getByRole("radio", { name: "Specific" }));
    await user.type(screen.getByPlaceholderText("Search time series to add"), "ts-9{Enter}");

    const chip = document.querySelector('[data-scope-resource="ts-9"]') as HTMLElement;
    expect(within(chip).getByText("ts-9 name")).toBeInTheDocument();
    expect(within(chip).getByText("ts-9")).toBeInTheDocument();
    expect(onDraft).toHaveBeenLastCalledWith(
      expect.objectContaining({
        mode: "specific",
        resources: [expect.objectContaining({ externalId: "ts-9" })],
      })
    );

    await user.click(screen.getByRole("button", { name: "Remove ts-9 name" }));
    expect(onDraft).toHaveBeenLastCalledWith(expect.objectContaining({ resources: [] }));
  });

  it("adds several selected shapes at once, unlinked ones as explicit assignments", async () => {
    const user = userEvent.setup();
    const onDraft = vi.fn();
    const canvas = fakeCanvas([shapes[0]!, shapes[2]!, shapes[3]!]);
    render(<Harness g={group([ASSET_VIEW, TS_VIEW])} canvas={canvas} onDraft={onDraft} />);
    await user.click(screen.getByRole("radio", { name: "Specific" }));
    await user.click(screen.getByRole("button", { name: "Add selected on canvas (3)" }));

    expect(onDraft).toHaveBeenLastCalledWith({
      mode: "specific",
      resources: [
        { externalId: "ts-1", kind: "timeseries", name: "Flow 1" },
        { externalId: "pump-1", kind: "asset", name: "Pump 1" },
      ],
      unlinkedShapeKeys: ["free-rect"],
    });
    const assets = document.querySelector('[data-scope-kind="asset"]') as HTMLElement;
    const series = document.querySelector('[data-scope-kind="timeseries"]') as HTMLElement;
    expect(within(assets).getByText("Pump 1")).toBeInTheDocument();
    expect(within(series).getByText("Flow 1")).toBeInTheDocument();
    expect(screen.getByText("1 unlinked shape")).toBeInTheDocument();
    expect(screen.getByTestId("scope-shape-count")).toHaveTextContent(
      "Applies to 3 shapes on this blueprint"
    );
  });

  it("can't add a selection when nothing is selected", async () => {
    const user = userEvent.setup();
    render(<Harness g={group([TS_VIEW])} canvas={fakeCanvas()} />);
    await user.click(screen.getByRole("radio", { name: "Specific" }));
    expect(screen.getByRole("button", { name: "Add selected on canvas" })).toBeDisabled();
  });

  it("warns per kind when a mixed group has resources of only one kind", () => {
    render(<Harness g={group([ASSET_VIEW, TS_VIEW], ["ts-1"])} canvas={fakeCanvas()} />);
    expect(
      screen.getByText("No asset chosen: the group's asset rules apply to none.")
    ).toBeInTheDocument();
    expect(
      screen.queryByText("No time series chosen: the group's time series rules apply to none.")
    ).not.toBeInTheDocument();
  });

  it("counts the shapes in scope and shows them on the blueprint", async () => {
    const user = userEvent.setup();
    const canvas = fakeCanvas();
    const onShow = vi.fn();
    render(<Harness g={group([TS_VIEW])} canvas={canvas} onShowOnBlueprint={onShow} />);
    expect(screen.getByTestId("scope-shape-count")).toHaveTextContent(
      "Applies to 2 shapes on this blueprint"
    );
    await user.click(screen.getByRole("button", { name: "Show on blueprint" }));
    expect(canvas.showShapes).toHaveBeenCalledWith(["chip-1", "chip-2"]);
    expect(onShow).toHaveBeenCalled();
  });

  it("waits for the views' kinds before counting", () => {
    render(<Harness g={group([TS_VIEW])} canvas={fakeCanvas()} kindsLoading />);
    expect(screen.getByTestId("scope-shape-count")).toHaveTextContent("Counting shapes…");
    expect(screen.queryByRole("button", { name: "Show on blueprint" })).not.toBeInTheDocument();
  });

  it("shows no count without a canvas (Rule Library)", () => {
    render(<Harness g={group([TS_VIEW], ["ts-1"])} />);
    expect(screen.queryByTestId("scope-shape-count")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Add selected/ })).not.toBeInTheDocument();
  });

  it("is read-only with its reason", () => {
    render(
      <Harness
        g={group([TS_VIEW], ["ts-1"])}
        canvas={fakeCanvas([shapes[0]!])}
        readOnlyReason="Library rule group: change where it applies in the Rule Library."
      />
    );
    expect(
      screen.getByText("Library rule group: change where it applies in the Rule Library.")
    ).toBeInTheDocument();
    expect(screen.getByRole("radio", { name: "Specific" })).toBeDisabled();
    expect(screen.queryByRole("button", { name: /Remove/ })).not.toBeInTheDocument();
    expect(screen.queryByPlaceholderText("Search time series to add")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /Add selected/ })).not.toBeInTheDocument();
  });

  it("shows a group in a bulk-apply bundle as All, read-only", () => {
    render(
      <Harness
        g={group([TS_VIEW], ["ts-1"])}
        canvas={fakeCanvas()}
        ruleBundles={[{ id: "b", name: "B", ruleGroupIds: ["g"], enabled: true, bulkApply: true }]}
      />
    );
    expect(screen.getByText(BULK_APPLY_SCOPE_REASON)).toBeInTheDocument();
    expect(screen.getByRole("radio", { name: "All time series" })).toBeChecked();
    expect(screen.getByRole("radio", { name: "All time series" })).toBeDisabled();
    expect(screen.getByTestId("scope-shape-count")).toHaveTextContent("Applies to 2 shapes");
  });
});

describe("RuleGroupScopeSummary", () => {
  it("says All for a group without tags or in a bulk-apply bundle", () => {
    const { rerender } = render(<RuleGroupScopeSummary group={group([TS_VIEW])} kinds={kinds} />);
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent("All time series");
    rerender(
      <RuleGroupScopeSummary group={group([TS_VIEW], ["ts-1"])} kinds={kinds} inBulkApplyBundle />
    );
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent("All time series");
  });

  it("says a group without rules has no rules yet, scoped or not", () => {
    const { rerender } = render(<RuleGroupScopeSummary group={group([])} kinds={kinds} />);
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent(/^No rules yet$/);
    rerender(<RuleGroupScopeSummary group={group([], ["a"])} kinds={kinds} inBulkApplyBundle />);
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent(/^No rules yet$/);
  });

  it("shows one line with the resource count, never chips", () => {
    const tags = Array.from({ length: 30 }, (_, n) => `asset-${n}`);
    render(<RuleGroupScopeSummary group={group([ASSET_VIEW], tags)} kinds={kinds} />);
    const summary = screen.getByTestId("rule-group-scope-summary");
    expect(summary).toHaveTextContent(/^30 assets$/);
    expect(summary.children).toHaveLength(0);
    expect(document.querySelectorAll("[data-scope-resource]")).toHaveLength(0);
  });

  it("counts per kind and calls a resource of unknown kind a resource", () => {
    const both = group([ASSET_VIEW, TS_VIEW], ["a", "b"]);
    const { rerender } = render(<RuleGroupScopeSummary group={both} kinds={kinds} />);
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent("2 resources");
    rerender(<RuleGroupScopeSummary group={group([TS_VIEW], ["t1", "t2", "t3"])} kinds={kinds} />);
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent("3 time series");
  });

  it("names a single resource, by name when known", () => {
    const { rerender } = render(
      <RuleGroupScopeSummary group={group([ASSET_VIEW], ["23-FV-92542"])} kinds={kinds} />
    );
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent(
      "1 asset: 23-FV-92542"
    );
    rerender(
      <RuleGroupScopeSummary
        group={group([ASSET_VIEW], ["23-FV-92542"])}
        kinds={kinds}
        names={new Map([["23-FV-92542", "Feed valve"]])}
      />
    );
    expect(screen.getByTestId("rule-group-scope-summary")).toHaveTextContent("1 asset: Feed valve");
  });

  it("lists names on hover, at most 20, then +N more", async () => {
    const tags = Array.from({ length: 25 }, (_, n) => `a-${String(n).padStart(2, "0")}`);
    render(
      <RuleGroupScopeSummary
        group={group([ASSET_VIEW], tags)}
        kinds={kinds}
        names={new Map([["a-00", "First pump"]])}
      />
    );
    await userEvent.hover(screen.getByTestId("rule-group-scope-summary"));
    expect(await screen.findByText("First pump")).toBeInTheDocument();
    expect(screen.getByText("a-19")).toBeInTheDocument();
    expect(screen.queryByText("a-20")).not.toBeInTheDocument();
    expect(screen.getByText("+5 more")).toBeInTheDocument();
  });
});
