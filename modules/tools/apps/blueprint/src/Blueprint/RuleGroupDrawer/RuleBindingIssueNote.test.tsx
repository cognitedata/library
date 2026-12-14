import type { PropertyBinding } from "@/Blueprint/typings";
import type { BindingViewIndex } from "@/utils/cdf/data-sources/resolve-binding";
import type { SourceViewDefinition } from "@/utils/cdf/data-sources/view-definitions";
import { viewKey } from "@/utils/cdf/data-sources/view-ref";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { RuleBindingIssueNote } from "./RuleBindingIssueNote";
import { type RuleValueStatusByRule, ruleValueStatusAtom } from "./rule-value-status";

const loadIndex = vi.hoisted(() => vi.fn());
vi.mock("@/utils/cdf/data-sources/catalog", () => ({ loadBindingViewIndex: loadIndex }));
vi.mock("@/utils/react", () => ({ useSDK: () => ({ sdk: {} }) }));

const ASSET = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const DEMO = { space: "sp_blueprint_demo", externalId: "BlueprintDemoAsset", version: "v1" };

const def = (
  ref: typeof ASSET,
  props: string[],
  chain: (typeof ASSET)[] = []
): SourceViewDefinition => ({
  ref,
  implementsChain: chain,
  kind: "asset",
  properties: props.map((identifier) => ({ identifier, category: "text" as never })),
});

const binding = (property: string): PropertyBinding =>
  ({
    space: ASSET.space,
    view: ASSET.externalId,
    version: ASSET.version,
    property,
    extractor: "NAME",
  }) as PropertyBinding;

function renderNote(bindings: PropertyBinding[]) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <RuleBindingIssueNote bindings={bindings} />
    </QueryClientProvider>
  );
}

describe("RuleBindingIssueNote", () => {
  beforeEach(() => loadIndex.mockReset());

  it("says when a property is in neither the bound view nor a view that extends it", async () => {
    const asset = def(ASSET, ["name"]);
    const demo = def(DEMO, ["corrosionRate"], [ASSET]);
    const index: BindingViewIndex = {
      definitions: new Map([
        [viewKey(ASSET), asset],
        [viewKey(DEMO), demo],
      ]),
      implementers: new Map([[viewKey(ASSET), [demo]]]),
    };
    loadIndex.mockResolvedValue(index);
    renderNote([binding("riskCategory")]);
    await waitFor(() =>
      expect(screen.getByTestId("rule-binding-issue").textContent).toBe(
        "Risk Category isn't in CogniteAsset or the views that extend it"
      )
    );
  });

  it("shows nothing when a view that extends the bound view has the property", async () => {
    const asset = def(ASSET, ["name"]);
    const demo = def(DEMO, ["corrosionRate"], [ASSET]);
    loadIndex.mockResolvedValue({
      definitions: new Map([
        [viewKey(ASSET), asset],
        [viewKey(DEMO), demo],
      ]),
      implementers: new Map([[viewKey(ASSET), [demo]]]),
    } satisfies BindingViewIndex);
    renderNote([binding("corrosionRate")]);
    await waitFor(() => expect(loadIndex).toHaveBeenCalled());
    expect(screen.queryByTestId("rule-binding-issue")).toBeNull();
  });

  it("does not keep a partial view index: it throws so the read is retried", async () => {
    const asset = def(ASSET, ["name"]);
    const demo = def(DEMO, ["corrosionRate"], [ASSET]);
    // The view list failed: the first answer has no implementing views (and says so).
    loadIndex.mockResolvedValueOnce({
      definitions: new Map([[viewKey(ASSET), asset]]),
      implementers: new Map(),
      complete: false,
    } satisfies BindingViewIndex);
    loadIndex.mockResolvedValue({
      definitions: new Map([
        [viewKey(ASSET), asset],
        [viewKey(DEMO), demo],
      ]),
      implementers: new Map([[viewKey(ASSET), [demo]]]),
      complete: true,
    } satisfies BindingViewIndex);
    const client = new QueryClient({ defaultOptions: { queries: {} } });
    render(
      <QueryClientProvider client={client}>
        <RuleBindingIssueNote bindings={[binding("corrosionRate")]} />
      </QueryClientProvider>
    );
    await waitFor(() => expect(loadIndex).toHaveBeenCalledTimes(2), { timeout: 5000 });
    // The partial answer never showed "Corrosion Rate isn't in ...".
    expect(screen.queryByTestId("rule-binding-issue")).toBeNull();
  });

  describe("evaluation status", () => {
    function renderWithStatus(status: RuleValueStatusByRule) {
      loadIndex.mockResolvedValue({
        definitions: new Map(),
        implementers: new Map(),
      } satisfies BindingViewIndex);
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
      return render(
        <RecoilRoot initializeState={({ set }) => set(ruleValueStatusAtom, status)}>
          <QueryClientProvider client={client}>
            <RuleBindingIssueNote bindings={[binding("corrosionRate")]} ruleId="r1" />
          </QueryClientProvider>
        </RecoilRoot>
      );
    }

    it("says a read failed and is being retried", () => {
      renderWithStatus({
        r1: {
          state: "retrying",
          property: "corrosionRate",
          displayName: "Corrosion Rate",
          shapeCount: 12,
          totalShapes: 40,
        },
      });
      const note = screen.getByTestId("rule-value-status");
      expect(note.textContent).toBe("Couldn't read Corrosion Rate for 12 shapes. Retrying…");
      expect(note.className).toContain("text-amber-700");
    });

    it("says how many shapes have no value, naming the property by its humanized name", () => {
      renderWithStatus({
        r1: { state: "noValue", property: "corrosionRate", shapeCount: 3, totalShapes: 40 },
      });
      const note = screen.getByTestId("rule-value-status");
      expect(note.textContent).toBe("No Corrosion Rate value on 3 of 40 shapes");
      expect(note.className).toContain("text-gray-500");
    });

    it("shows nothing for another rule", () => {
      renderWithStatus({
        other: { state: "noValue", property: "x", shapeCount: 1, totalShapes: 2 },
      });
      expect(screen.queryByTestId("rule-value-status")).toBeNull();
    });
  });
});
