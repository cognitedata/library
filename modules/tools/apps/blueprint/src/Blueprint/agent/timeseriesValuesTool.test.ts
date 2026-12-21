import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";
import { handleGetBlueprintTimeseriesValues } from "./timeseriesValuesTool";

describe("handleGetBlueprintTimeseriesValues", () => {
  it("returns latest value for a timeseries chip on the canvas", async () => {
    const sdk = createMockCogniteClient();
    const now = Date.UTC(2026, 5, 1, 12, 0, 0);
    vi.mocked(sdk.instances.retrieve).mockResolvedValue({ items: [] } as never);
    vi.mocked(sdk.datapoints.retrieveLatest).mockResolvedValue([
      {
        id: 0,
        externalId: "ts-1",
        instanceId: { space: "cdf_cdm", externalId: "ts-1" },
        isString: false,
        datapoints: [{ timestamp: new Date(now), value: 42.5 }],
      },
    ] as never);

    const bp = makeBlueprintDefinition({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { id: "chip-1", coreTimeseriesExternalId: "ts-1", coreTimeseriesName: "TI-100" },
          children: [],
        },
      ] as never,
    });

    const result = await handleGetBlueprintTimeseriesValues({}, bp, sdk, getAppSettingsFromNode());
    expect(result.ok).toBe(true);
    expect(result.text).toContain("42.5");
  });

  it("returns empty note when blueprint has no timeseries shapes", async () => {
    const sdk = createMockCogniteClient();
    const result = await handleGetBlueprintTimeseriesValues(
      {},
      makeBlueprintDefinition({ ornateShapes: [] }),
      sdk,
      getAppSettingsFromNode()
    );
    expect(result.ok).toBe(true);
  });
});
