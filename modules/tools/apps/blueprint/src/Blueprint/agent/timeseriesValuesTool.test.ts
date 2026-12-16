import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { handleGetBlueprintTimeseriesValues } from "./timeseriesValuesTool";

// Every read goes through the SDK boundary (instances, views, datapoints, units): no module mocks.

const NOW = Date.UTC(2026, 5, 1, 12, 0, 0);
const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" } as const;
const ASSET_VIEW = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" } as const;

type Reading = { timestamp: number; value: unknown };
type LatestEntry = {
  space?: string;
  externalId: string;
  reading?: Reading;
  /** The reading before `reading` (answered when `before` equals the reading's timestamp). */
  previous?: Reading;
  unit?: string;
  unitExternalId?: string;
};
type Node = { space?: string; externalId: string; props: Record<string, unknown> };

function chip(id: string, externalId: string, extra: Record<string, unknown> = {}) {
  return {
    className: "Rect",
    attrs: { id, coreTimeseriesExternalId: externalId, coreTimeseriesName: externalId, ...extra },
    children: [],
  };
}

function blueprint(
  shapes: ReturnType<typeof chip>[],
  ruleGroups: ReturnType<typeof makeRuleGroup>[] = []
): BlueprintDefinition {
  return makeBlueprintDefinition({
    ornateShapes: shapes as never,
    ruleGroups,
    ruleBundles: [],
    shapeRuleGroups: {},
  });
}

const latestValue = (view: { space: string; externalId: string; version: string } = TS_VIEW) => ({
  space: view.space,
  view: view.externalId,
  version: view.version,
  property: "latest_value",
  extractor: "CURRENT_VALUE",
});

function rule(id: string, expression: string, fill = "#ef4444", bindings = [latestValue()]) {
  return makeRule({ id, name: id, expression, output: { fill }, propertyBinding: bindings });
}

/** `instances.retrieve`: answers the requested nodes that exist, under the requested view. */
function mockNodes(sdk: CogniteClient, nodes: Node[]) {
  vi.mocked(sdk.instances.retrieve).mockImplementation((async (request: {
    sources?: Array<{ source: { space: string; externalId: string; version: string } }>;
    items: Array<{ space: string; externalId: string }>;
  }) => {
    const view = request.sources?.[0]?.source ?? TS_VIEW;
    return {
      items: request.items.flatMap((item) => {
        const node = nodes.find(
          (n) => (n.space ?? "cdf_cdm") === item.space && n.externalId === item.externalId
        );
        if (!node) return [];
        return [
          {
            instanceType: "node",
            space: item.space,
            externalId: item.externalId,
            properties: { [view.space]: { [`${view.externalId}/${view.version}`]: node.props } },
          },
        ];
      }),
    };
  }) as never);
}

/** `datapoints.retrieveLatest` by node; a request whose `before` is the reading's time gets `previous`. */
function mockLatest(sdk: CogniteClient, entries: LatestEntry[]) {
  vi.mocked(sdk.datapoints.retrieveLatest).mockImplementation((async (
    items: Array<{ instanceId?: { space: string; externalId: string }; before?: unknown }>
  ) =>
    items.flatMap((item) => {
      const entry = entries.find(
        (e) =>
          (e.space ?? "cdf_cdm") === item.instanceId?.space &&
          e.externalId === item.instanceId?.externalId
      );
      if (!entry) return [];
      const point =
        entry.reading && item.before === entry.reading.timestamp ? entry.previous : entry.reading;
      return [
        {
          id: 0,
          externalId: entry.externalId,
          instanceId: item.instanceId,
          isString: typeof point?.value === "string",
          ...(entry.unit !== undefined && { unit: entry.unit }),
          ...(entry.unitExternalId !== undefined && { unitExternalId: entry.unitExternalId }),
          datapoints: point ? [{ timestamp: new Date(point.timestamp), value: point.value }] : [],
        },
      ];
    })) as never);
}

/** Raw window datapoints: per series node, the listed points inside `[start, end)`, oldest first. */
function mockWindow(sdk: CogniteClient, bySeries: Record<string, Reading[]>) {
  vi.mocked(sdk.datapoints.retrieve).mockImplementation((async (query: {
    items: Array<{ instanceId?: { space: string; externalId: string } }>;
    start: number;
    end: number;
  }) => {
    const id = query.items[0]?.instanceId;
    if (!id) return [];
    return [
      {
        id: 0,
        instanceId: id,
        isString: false,
        datapoints: (bySeries[id.externalId] ?? [])
          .filter((p) => p.timestamp >= query.start && p.timestamp < query.end)
          .sort((a, b) => a.timestamp - b.timestamp)
          .map((p) => ({ timestamp: new Date(p.timestamp), value: p.value })),
      },
    ];
  }) as never);
}

/** `views.retrieve` with real definitions, so bindings are checked against the defined properties. */
function mockViews(sdk: CogniteClient, extraTsProperties: string[] = []) {
  const prop = (name: string) => ({
    container: { space: "cdf_cdm", externalId: "CogniteTimeSeries" },
    containerPropertyIdentifier: name,
    type: { type: "float64" },
  });
  const defs = [
    {
      ...TS_VIEW,
      implements: [],
      properties: Object.fromEntries(["name", ...extraTsProperties].map((p) => [p, prop(p)])),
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
}

type SnapshotItem = {
  externalId: string;
  space: string;
  unit: string | null;
  current: { value: unknown; timestamp: string | null };
  previous?: { value: unknown; timestamp: string | null };
  delta?: number;
};
type ExceedanceItem = {
  externalId: string;
  ruleGroupName?: string;
  noRuleGroups?: boolean;
  note?: string;
  totalDatapoints: number;
  exceedanceCount: number;
  exceedances?: Array<{ timestamp: string; value: unknown; ruleName: string | null }>;
};

async function run(
  sdk: CogniteClient,
  bp: BlueprintDefinition,
  args: Record<string, unknown> = {}
): Promise<{ ok: boolean; items: unknown[]; text: string }> {
  const result = await handleGetBlueprintTimeseriesValues(args, bp, sdk, getAppSettingsFromNode());
  const parsed = result.ok ? (JSON.parse(result.text ?? "{}") as { items: unknown[] }) : undefined;
  return { ok: result.ok, items: parsed?.items ?? [], text: result.text ?? "" };
}

const iso = (ms: number) => new Date(ms).toISOString();

beforeEach(() => {
  vi.spyOn(Date, "now").mockReturnValue(NOW);
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe("get_timeseries_values: latest values", () => {
  it("keeps series with the same externalId in different spaces apart", async () => {
    const sdk = createMockCogniteClient();
    mockLatest(sdk, [
      { space: "space_a", externalId: "ts-1", reading: { timestamp: NOW - 1_000, value: 11 } },
      { space: "space_b", externalId: "ts-1", reading: { timestamp: NOW - 2_000, value: 22 } },
    ]);
    const bp = blueprint([
      chip("chip-a", "ts-1", { coreTimeseriesSpace: "space_a" }),
      chip("chip-b", "ts-1", { coreTimeseriesSpace: "space_b" }),
    ]);

    const { ok, items } = await run(sdk, bp);

    expect(ok).toBe(true);
    const bySpace = Object.fromEntries((items as SnapshotItem[]).map((i) => [i.space, i]));
    expect(Object.keys(bySpace).sort()).toEqual(["space_a", "space_b"]);
    expect(bySpace.space_a?.current).toEqual({ value: 11, timestamp: iso(NOW - 1_000) });
    expect(bySpace.space_b?.current).toEqual({ value: 22, timestamp: iso(NOW - 2_000) });
  });

  it("resolves units: catalog symbol, then the response unit, then the saved unit; placeholders are no unit", async () => {
    const sdk = createMockCogniteClient();
    (sdk as unknown as { units: unknown }).units = {
      list: vi.fn().mockResolvedValue({
        items: [{ externalId: "temperature:deg_c", symbol: "°C" }],
        next: undefined,
      }),
    };
    mockNodes(sdk, [
      // The node's unit points at the Units catalog: its symbol wins over the response text.
      {
        externalId: "ts-catalog",
        props: { unit: { space: "cdf_cdm_units", externalId: "temperature:deg_c" } },
      },
    ]);
    const reading = { timestamp: NOW - 1_000, value: 1 };
    mockLatest(sdk, [
      { externalId: "ts-catalog", reading, unit: "degC" },
      { externalId: "ts-response", reading, unit: "bar" },
      { externalId: "ts-placeholder", reading, unit: "no value" },
      { externalId: "ts-none", reading },
    ]);
    const bp = blueprint([
      chip("c1", "ts-catalog", { coreTimeseriesUnit: "K" }),
      chip("c2", "ts-response", { coreTimeseriesUnit: "psi" }),
      chip("c3", "ts-placeholder", { coreTimeseriesUnit: "kPa" }),
      chip("c4", "ts-none", { coreTimeseriesUnit: "no value" }),
    ]);

    const { items } = await run(sdk, bp);

    const unitOf = Object.fromEntries((items as SnapshotItem[]).map((i) => [i.externalId, i.unit]));
    expect(unitOf).toEqual({
      "ts-catalog": "°C",
      "ts-response": "bar",
      "ts-placeholder": "kPa",
      "ts-none": null,
    });
  });

  it("reads the previous value with `before` = the current timestamp and gives a delta only for numbers", async () => {
    const sdk = createMockCogniteClient();
    mockLatest(sdk, [
      {
        externalId: "ts-num",
        reading: { timestamp: NOW - 1_000, value: 42 },
        previous: { timestamp: NOW - 61_000, value: 40 },
      },
      {
        externalId: "ts-text",
        reading: { timestamp: NOW - 2_000, value: "OPEN" },
        previous: { timestamp: NOW - 62_000, value: "CLOSED" },
      },
      // No reading before the current one.
      { externalId: "ts-first", reading: { timestamp: NOW - 3_000, value: 7 } },
    ]);
    const bp = blueprint([chip("c1", "ts-num"), chip("c2", "ts-text"), chip("c3", "ts-first")]);

    const { items } = await run(sdk, bp, { includePrevious: true });

    const calls = vi.mocked(sdk.datapoints.retrieveLatest).mock.calls;
    expect(calls).toHaveLength(2);
    const previousRequest = calls[1]?.[0] as Array<{
      instanceId: { externalId: string };
      before: number;
    }>;
    expect(
      Object.fromEntries(previousRequest.map((r) => [r.instanceId.externalId, r.before]))
    ).toEqual({ "ts-num": NOW - 1_000, "ts-text": NOW - 2_000, "ts-first": NOW - 3_000 });

    const byId = Object.fromEntries((items as SnapshotItem[]).map((i) => [i.externalId, i]));
    expect(byId["ts-num"]?.previous).toEqual({ value: 40, timestamp: iso(NOW - 61_000) });
    expect(byId["ts-num"]?.delta).toBe(2);
    expect(byId["ts-text"]?.previous).toEqual({ value: "CLOSED", timestamp: iso(NOW - 62_000) });
    expect(byId["ts-text"]).not.toHaveProperty("delta");
    expect(byId["ts-first"]?.previous).toEqual({ value: null, timestamp: null });
    expect(byId["ts-first"]).not.toHaveProperty("delta");
  });

  it("reports a missing latest value as null, never 0", async () => {
    const sdk = createMockCogniteClient();
    mockLatest(sdk, [
      { externalId: "ts-null", reading: { timestamp: NOW - 1_000, value: null } },
      { externalId: "ts-empty" },
    ]);
    const bp = blueprint([chip("c1", "ts-null"), chip("c2", "ts-empty"), chip("c3", "ts-unknown")]);

    const { ok, items } = await run(sdk, bp, { includePrevious: true });

    expect(ok).toBe(true);
    for (const item of items as SnapshotItem[]) {
      expect(item.current).toEqual({ value: null, timestamp: null });
      expect(item).not.toHaveProperty("delta");
    }
    expect(items).toHaveLength(3);
  });
});

describe("get_timeseries_values: exceedance", () => {
  it("evaluates the newest points when the window holds more than datapointLimit", async () => {
    const sdk = createMockCogniteClient();
    mockLatest(sdk, []);
    // A point every 10 ms over the whole hour: far more than one page (10,000) per slice, so the
    // reader has to narrow its slices. Only the 5 newest points are above the limit.
    const STEP = 10;
    let windowEnd = 0;
    vi.mocked(sdk.datapoints.retrieve).mockImplementation((async (query: {
      items: Array<{ instanceId?: { space: string; externalId: string } }>;
      start: number;
      end: number;
      limit: number;
    }) => {
      windowEnd ||= query.end;
      const newestTs = Math.floor((windowEnd - 1) / STEP) * STEP;
      const datapoints: Array<{ timestamp: Date; value: number }> = [];
      for (
        let t = Math.ceil(query.start / STEP) * STEP;
        t < query.end && datapoints.length < query.limit;
        t += STEP
      ) {
        datapoints.push({ timestamp: new Date(t), value: t > newestTs - 5 * STEP ? 99 : 10 });
      }
      return [{ id: 0, instanceId: query.items[0]?.instanceId, isString: false, datapoints }];
    }) as never);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [makeRuleGroup({ id: "g", name: "Limits", rules: [rule("High", "latest_value > 50")] })]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1, datapointLimit: 5 });

    const queries = vi
      .mocked(sdk.datapoints.retrieve)
      .mock.calls.map((c) => c[0] as unknown as { start: number; end: number });
    // The first slice was too dense and was narrowed before anything was kept.
    expect(queries.length).toBeGreaterThan(1);
    expect(queries[1]!.end - queries[1]!.start).toBeLessThan(queries[0]!.end - queries[0]!.start);

    const item = (items as ExceedanceItem[])[0]!;
    expect(item.totalDatapoints).toBe(5);
    expect(item.exceedanceCount).toBe(5);
    const newestTs = Math.floor((windowEnd - 1) / STEP) * STEP;
    expect(item.exceedances?.map((e) => e.timestamp)).toEqual(
      [4, 3, 2, 1, 0].map((n) => iso(newestTs - n * STEP))
    );
  });

  it("includes the latest reading when the window read did not contain it", async () => {
    const sdk = createMockCogniteClient();
    mockWindow(sdk, { "ts-1": [{ timestamp: NOW - 120_000, value: 10 }] });
    mockLatest(sdk, [{ externalId: "ts-1", reading: { timestamp: NOW - 1_000, value: 99 } }]);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [makeRuleGroup({ id: "g", name: "Limits", rules: [rule("High", "latest_value > 50")] })]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    const item = (items as ExceedanceItem[])[0]!;
    expect(item.totalDatapoints).toBe(2);
    expect(item.exceedances).toEqual([
      expect.objectContaining({ timestamp: iso(NOW - 1_000), value: 99 }),
    ]);
  });

  it("does not add the latest reading twice when the window already has it", async () => {
    const sdk = createMockCogniteClient();
    mockWindow(sdk, { "ts-1": [{ timestamp: NOW - 1_000, value: 99 }] });
    mockLatest(sdk, [{ externalId: "ts-1", reading: { timestamp: NOW - 1_000, value: 99 } }]);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [makeRuleGroup({ id: "g", name: "Limits", rules: [rule("High", "latest_value > 50")] })]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    expect((items as ExceedanceItem[])[0]).toMatchObject({
      totalDatapoints: 1,
      exceedanceCount: 1,
    });
  });

  it("skips missing values instead of treating them as 0", async () => {
    const sdk = createMockCogniteClient();
    mockWindow(sdk, {
      "ts-1": [
        { timestamp: NOW - 50_000, value: null },
        { timestamp: NOW - 40_000, value: undefined },
        { timestamp: NOW - 30_000, value: Number.NaN },
        { timestamp: NOW - 20_000, value: 5 },
      ],
    });
    mockLatest(sdk, [{ externalId: "ts-1", reading: { timestamp: NOW - 10_000, value: null } }]);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      // Would fire on a 0.
      [makeRuleGroup({ id: "g", name: "Limits", rules: [rule("Low", "latest_value < 1")] })]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    expect((items as ExceedanceItem[])[0]).toMatchObject({
      totalDatapoints: 1,
      exceedanceCount: 0,
    });
  });

  it("applies an untagged group to every chip and a tagged group only to its series", async () => {
    const sdk = createMockCogniteClient();
    mockWindow(sdk, {
      "ts-1": [{ timestamp: NOW - 60_000, value: 99 }],
      "ts-2": [{ timestamp: NOW - 60_000, value: 99 }],
    });
    mockLatest(sdk, []);
    const bp = blueprint(
      [chip("c1", "ts-1"), chip("c2", "ts-2")],
      [
        makeRuleGroup({
          id: "g-all",
          name: "All chips",
          rules: [rule("All high", "latest_value > 50")],
        }),
        makeRuleGroup({
          id: "g-two",
          name: "Only ts-2",
          tags: ["ts-2"],
          rules: [rule("Two high", "latest_value > 50", "#f97316")],
        }),
      ]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    const byId = Object.fromEntries((items as ExceedanceItem[]).map((i) => [i.externalId, i]));
    expect(byId["ts-1"]?.ruleGroupName).toBe("All chips");
    expect(byId["ts-1"]?.exceedances?.map((e) => e.ruleName)).toEqual(["All high"]);
    expect(byId["ts-2"]?.ruleGroupName).toBe("All chips, Only ts-2");
    expect(byId["ts-2"]?.exceedances?.map((e) => e.ruleName)).toEqual(["All high", "Two high"]);
  });

  it("never runs an asset-only rule on a time series", async () => {
    const sdk = createMockCogniteClient();
    mockViews(sdk);
    mockWindow(sdk, { "ts-1": [{ timestamp: NOW - 60_000, value: 99 }] });
    mockLatest(sdk, []);
    // `latest_value` with CURRENT_VALUE would read the series' datapoint if this rule ran on it.
    const assetRule = rule("Asset high", "latest_value > 50", "#ef4444", [latestValue(ASSET_VIEW)]);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [
        makeRuleGroup({ id: "g-asset", name: "Asset only", rules: [assetRule] }),
        makeRuleGroup({
          id: "g-mixed",
          name: "Mixed",
          rules: [assetRule, rule("TS high", "latest_value > 50", "#f97316")],
        }),
      ]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    const item = (items as ExceedanceItem[])[0]!;
    // The asset-only group doesn't apply; in the mixed group only the time series rule runs.
    expect(item.ruleGroupName).toBe("Mixed");
    expect(item.exceedances?.map((e) => e.ruleName)).toEqual(["TS high"]);
  });

  it("only uses groups matching ruleGroupName", async () => {
    const sdk = createMockCogniteClient();
    mockWindow(sdk, { "ts-1": [{ timestamp: NOW - 60_000, value: 99 }] });
    mockLatest(sdk, []);
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [
        makeRuleGroup({
          id: "g-p",
          name: "Pressure limits",
          rules: [rule("P high", "latest_value > 50")],
        }),
        makeRuleGroup({
          id: "g-t",
          name: "Temperature limits",
          rules: [rule("T high", "latest_value > 50")],
        }),
      ]
    );

    const matched = await run(sdk, bp, { lookbackHours: 1, ruleGroupName: "TEMP" });
    const item = (matched.items as ExceedanceItem[])[0]!;
    expect(item.ruleGroupName).toBe("Temperature limits");
    expect(item.exceedances?.map((e) => e.ruleName)).toEqual(["T high"]);

    const none = await run(sdk, bp, { lookbackHours: 1, ruleGroupName: "flow" });
    expect((none.items as ExceedanceItem[])[0]).toMatchObject({
      noRuleGroups: true,
      exceedanceCount: 0,
      note: expect.stringContaining('"flow"'),
    });
  });

  it("combines a static view property with each datapoint's latest_value", async () => {
    const sdk = createMockCogniteClient();
    mockViews(sdk, ["alarmLimit"]);
    mockNodes(sdk, [{ externalId: "ts-1", props: { name: "TI-100", alarmLimit: 50 } }]);
    mockWindow(sdk, {
      "ts-1": [
        { timestamp: NOW - 120_000, value: 40 },
        { timestamp: NOW - 60_000, value: 99 },
      ],
    });
    mockLatest(sdk, []);
    const alarmLimit = {
      space: "cdf_cdm",
      view: "CogniteTimeSeries",
      version: "v1",
      property: "alarmLimit",
      extractor: "CURRENT_VALUE",
    };
    const bp = blueprint(
      [chip("c1", "ts-1")],
      [
        makeRuleGroup({
          id: "g",
          name: "Limits",
          rules: [
            rule("Over limit", "latest_value > alarmLimit", "#ef4444", [latestValue(), alarmLimit]),
          ],
        }),
      ]
    );

    const { items } = await run(sdk, bp, { lookbackHours: 1 });

    const item = (items as ExceedanceItem[])[0]!;
    expect(item.totalDatapoints).toBe(2);
    // alarmLimit is a defined property: read from the node (50), not replaced by each datapoint.
    expect(item.exceedances).toEqual([
      expect.objectContaining({ timestamp: iso(NOW - 60_000), value: 99, ruleName: "Over limit" }),
    ]);
  });
});
