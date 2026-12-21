import type { PropertyBinding } from "@/Blueprint/typings";
import type { BindingViewIndex } from "@/utils/cdf/data-sources/resolve-binding";
import type { SourceViewDefinition } from "@/utils/cdf/data-sources/view-definitions";
import { viewKey } from "@/utils/cdf/data-sources/view-ref";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RuleBindingIssueNote } from "./RuleBindingIssueNote";
import { ruleValueStatusAtom } from "./rule-value-status";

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

describe("RuleBindingIssueNote", () => {
  beforeEach(() => loadIndex.mockReset());

  it("reports missing property and stays silent when an extending view defines it", async () => {
    const asset = def(ASSET, ["name"]);
    const demo = def(DEMO, ["corrosionRate"], [ASSET]);
    loadIndex.mockResolvedValue({
      definitions: new Map([
        [viewKey(ASSET), asset],
        [viewKey(DEMO), demo],
      ]),
      implementers: new Map([[viewKey(ASSET), [demo]]]),
    } satisfies BindingViewIndex);

    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const { rerender } = render(
      <QueryClientProvider client={client}>
        <RuleBindingIssueNote bindings={[binding("riskCategory")]} />
      </QueryClientProvider>
    );
    await waitFor(() =>
      expect(screen.getByTestId("rule-binding-issue").textContent).toBe(
        "Risk Category isn't in CogniteAsset or the views that extend it"
      )
    );

    rerender(
      <QueryClientProvider client={client}>
        <RuleBindingIssueNote bindings={[binding("corrosionRate")]} />
      </QueryClientProvider>
    );
    expect(screen.queryByTestId("rule-binding-issue")).toBeNull();
  });

  it("renders retrying and noValue evaluation status notes", () => {
    loadIndex.mockResolvedValue({
      definitions: new Map(),
      implementers: new Map(),
    } satisfies BindingViewIndex);
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <RecoilRoot
        initializeState={({ set }) =>
          set(ruleValueStatusAtom, {
            r1: {
              state: "retrying",
              property: "corrosionRate",
              displayName: "Corrosion Rate",
              shapeCount: 12,
              totalShapes: 40,
            },
          })
        }
      >
        <QueryClientProvider client={client}>
          <RuleBindingIssueNote bindings={[binding("corrosionRate")]} ruleId="r1" />
        </QueryClientProvider>
      </RecoilRoot>
    );
    expect(screen.getByTestId("rule-value-status").textContent).toBe(
      "Couldn't read Corrosion Rate for 12 shapes. Retrying…"
    );
  });
});
