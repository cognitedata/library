import type { PropertyBinding } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { type LinkedShapeRef, fetchBindingValues } from "./binding-values";
import { bindingValueKey } from "./resolve-binding";

const TS_VIEW = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" } as const;
const READ_AT = Date.UTC(2026, 5, 1, 12, 0, 0);

const binding = (property: string, extractor: string): PropertyBinding => ({
  space: TS_VIEW.space,
  view: TS_VIEW.externalId,
  version: TS_VIEW.version,
  property,
  extractor,
});

function mockSdk(): CogniteClient {
  const sdk = createMockCogniteClient();
  const prop = (name: string) => ({
    container: { space: "cdf_cdm", externalId: "CogniteTimeSeries" },
    containerPropertyIdentifier: name,
    type: { type: "float64" },
  });
  vi.mocked(sdk.views.retrieve).mockResolvedValue({
    items: [
      {
        ...TS_VIEW,
        implements: [],
        properties: {
          name: prop("name"),
          alarmLimit: prop("alarmLimit"),
          lastReadAt: prop("lastReadAt"),
        },
      },
    ],
  } as never);
  vi.mocked(sdk.instances.retrieve).mockResolvedValue({
    items: [
      {
        instanceType: "node",
        space: "sp",
        externalId: "ts-1",
        properties: {
          cdf_cdm: { "CogniteTimeSeries/v1": { name: "TI-100", alarmLimit: 50, lastReadAt: null } },
        },
      },
    ],
  } as never);
  vi.mocked(sdk.datapoints.retrieveLatest).mockResolvedValue([
    {
      id: 0,
      instanceId: { space: "sp", externalId: "ts-1" },
      isString: false,
      datapoints: [{ timestamp: new Date(READ_AT), value: 42 }],
    },
  ] as never);
  return sdk;
}

describe("fetchBindingValues", () => {
  it("lists a time series shape's own datapoint bindings, excluding defined view properties", async () => {
    const sdk = mockSdk();
    const latest = binding("latest_value", "CURRENT_VALUE");
    const reading = binding("reading", "CURRENT_VALUE");
    const alarmLimit = binding("alarmLimit", "CURRENT_VALUE");
    const lastReadAt = binding("lastReadAt", "TIMESTAMP");
    const result = await fetchBindingValues(sdk, {
      bindingsByShape: new Map([["s1", [latest, reading, alarmLimit, lastReadAt]]]),
      linkedRefs: new Map<string, LinkedShapeRef>([
        ["s1", { space: "sp", externalId: "ts-1", resourceType: "timeseries" }],
      ]),
      timeSeriesView: TS_VIEW,
      bindingViewKinds: undefined,
    });

    expect(result.ownDatapointBindingsByShape.get("s1")?.map(bindingValueKey)).toEqual([
      bindingValueKey(latest),
      bindingValueKey(reading),
    ]);
    expect(result.valuesByShape.s1?.[bindingValueKey(latest)]).toBe(42);
    expect(result.valuesByShape.s1?.[bindingValueKey(alarmLimit)]).toBe(50);
  });
});
