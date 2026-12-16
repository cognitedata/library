import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { type LinkedShapeRef, fetchBindingValues } from "./binding-values";
import { bindingValueKey } from "./resolve-binding";

const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" } as const;
const ASSET_VIEW = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" } as const;
const READ_AT = Date.UTC(2026, 5, 1, 12, 0, 0);

const binding = (
  view: { space: string; externalId: string; version: string },
  property: string,
  extractor: string
): PropertyBinding => ({
  space: view.space,
  view: view.externalId,
  version: view.version,
  property,
  extractor,
});

/** Real view definitions: the series view defines `alarmLimit` and `lastReadAt`. */
function mockSdk(): CogniteClient {
  const sdk = createMockCogniteClient();
  const prop = (name: string) => ({
    container: { space: "cdf_cdm", externalId: "CogniteTimeSeries" },
    containerPropertyIdentifier: name,
    type: { type: "float64" },
  });
  const defs = [
    {
      ...TS_VIEW,
      implements: [],
      properties: {
        name: prop("name"),
        alarmLimit: prop("alarmLimit"),
        lastReadAt: prop("lastReadAt"),
      },
    },
    { ...ASSET_VIEW, implements: [], properties: { name: prop("name") } },
  ];
  vi.mocked(sdk.views.retrieve).mockImplementation((async (
    refs: Array<{ space: string; externalId: string; version: string }>
  ) => ({
    items: defs.filter((d) =>
      refs.some(
        (r) => r.space === d.space && r.externalId === d.externalId && r.version === d.version
      )
    ),
  })) as never);
  // The series node holds alarmLimit; lastReadAt is defined but empty.
  vi.mocked(sdk.instances.retrieve).mockImplementation((async (request: {
    sources?: Array<{ source: { space: string; externalId: string; version: string } }>;
    items: Array<{ space: string; externalId: string }>;
  }) => {
    const view = request.sources?.[0]?.source;
    const isTsView = view?.externalId === TS_VIEW.externalId;
    return {
      items: request.items
        .filter((item) => item.externalId === "ts-1" && isTsView)
        .map((item) => ({
          instanceType: "node",
          space: item.space,
          externalId: item.externalId,
          properties: {
            cdf_cdm: {
              "CogniteTimeSeries/v1": { name: "TI-100", alarmLimit: 50, lastReadAt: null },
            },
          },
        })),
    };
  }) as never);
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (
    items: Array<{ instanceId?: { space: string; externalId: string } }>
  ) =>
    items
      .filter((item) => item.instanceId?.externalId === "ts-1")
      .map((item) => ({
        id: 0,
        instanceId: item.instanceId,
        isString: false,
        datapoints: [{ timestamp: new Date(READ_AT), value: 42 }],
      }))) as never);
  return sdk;
}

describe("fetchBindingValues: ownDatapointBindingsByShape", () => {
  it("lists a time series shape's own datapoint bindings, but not defined view properties", async () => {
    const sdk = mockSdk();
    const latest = binding(TS_VIEW, "latest_value", "CURRENT_VALUE");
    const reading = binding(TS_VIEW, "reading", "CURRENT_VALUE"); // not in the view
    const readingTs = binding(TS_VIEW, "readingTs", "TIMESTAMP"); // not in the view
    const alarmLimit = binding(TS_VIEW, "alarmLimit", "CURRENT_VALUE"); // defined, has a value
    const lastReadAt = binding(TS_VIEW, "lastReadAt", "TIMESTAMP"); // defined, empty
    const all = [latest, reading, readingTs, alarmLimit, lastReadAt];
    const assetBindings = [
      binding(ASSET_VIEW, "latest_value", "CURRENT_VALUE"),
      binding(ASSET_VIEW, "reading", "CURRENT_VALUE"),
    ];
    const linkedRefs = new Map<string, LinkedShapeRef>([
      ["chip", { space: "cdf_cdm", externalId: "ts-1", resourceType: "timeseries" }],
      ["box", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);

    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([
        ["chip", all],
        ["box", assetBindings],
      ]),
      linkedRefs,
      timeSeriesView: TS_VIEW,
      bindingViewKinds: new Map([
        ["cdf_cdm:CogniteTimeSeries/v1", "timeseries"],
        ["cdf_cdm:CogniteAsset/v1", "asset"],
      ]),
    });

    expect(result.ownDatapointBindingsByShape.get("chip")).toEqual([latest, reading, readingTs]);
    // An asset never reads datapoints of its own.
    expect(result.ownDatapointBindingsByShape.has("box")).toBe(false);

    expect(result.valuesByShape.chip).toEqual({
      [bindingValueKey(latest)]: 42,
      [bindingValueKey(reading)]: 42,
      [bindingValueKey(readingTs)]: READ_AT,
      // Defined properties are read from the node; an empty one stays missing (never a datapoint).
      [bindingValueKey(alarmLimit)]: 50,
    });
    expect(result.valuesByShape.box).toBeUndefined();
  });
});

describe("fetchBindingValues: failed latest reads", () => {
  it("counts a series whose latest read failed as incomplete, not as no value", async () => {
    const sdk = mockSdk();
    vi.mocked(sdk.datapoints.retrieveLatest).mockRejectedValue(
      Object.assign(new Error("boom"), { status: 400 })
    );
    const latest = binding(TS_VIEW, "latest_value", "CURRENT_VALUE");
    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([["chip", [latest]]]),
      linkedRefs: new Map<string, LinkedShapeRef>([
        ["chip", { space: "cdf_cdm", externalId: "ts-1", resourceType: "timeseries" }],
      ]),
      timeSeriesView: TS_VIEW,
      bindingViewKinds: new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries"]]),
    });
    expect(result.complete).toBe(false);
    expect(result.incompleteByShape.chip).toEqual([bindingValueKey(latest)]);
  });

  it("stays complete when the series simply has no datapoint", async () => {
    const sdk = mockSdk();
    vi.mocked(sdk.datapoints.retrieveLatest).mockResolvedValue([] as never);
    const latest = binding(TS_VIEW, "latest_value", "CURRENT_VALUE");
    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([["chip", [latest]]]),
      linkedRefs: new Map<string, LinkedShapeRef>([
        ["chip", { space: "cdf_cdm", externalId: "ts-1", resourceType: "timeseries" }],
      ]),
      timeSeriesView: TS_VIEW,
      bindingViewKinds: new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries"]]),
    });
    expect(result.complete).toBe(true);
  });
});
