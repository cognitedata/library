import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it, vi } from "vitest";

import { instanceSpaceKey, resolveInstanceSpacesForView } from "./instance-space";

const VIEW_A = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const VIEW_B = { space: "sp_demo", externalId: "DemoAsset", version: "v1" };

describe("resolveInstanceSpacesForView", () => {
  it("chooses the space per view, and undefined where the view has no data", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.instances.list).mockImplementation((async (query: {
      filter: { and: Array<{ hasData?: Array<{ externalId: string }> }> };
    }) => {
      const view = query.filter.and.find((c) => c.hasData)?.hasData?.[0]?.externalId;
      // The node sits in "demo-assets" for the demo view only.
      return {
        items: view === "DemoAsset" ? [{ space: "demo-assets", externalId: "A-1" }] : [],
      };
    }) as never);

    const instances = [{ externalId: "A-1", storedSpace: "cdf_cdm" }];
    const a = await resolveInstanceSpacesForView(sdk, instances, VIEW_A);
    const b = await resolveInstanceSpacesForView(sdk, instances, VIEW_B);
    const key = instanceSpaceKey("A-1", "cdf_cdm");
    expect(a.get(key)).toBeUndefined();
    expect(b.get(key)).toBe("demo-assets");
  });

  it("keeps the stored space when the view has the node there, and caches per view", async () => {
    const sdk = createMockCogniteClient();
    vi.mocked(sdk.instances.list).mockResolvedValue({
      items: [
        { space: "valhall-assets", externalId: "A-1" },
        { space: "other", externalId: "A-1" },
      ],
    } as never);
    const instances = [{ externalId: "A-1", storedSpace: "valhall-assets" }];
    const first = await resolveInstanceSpacesForView(sdk, instances, VIEW_B);
    await resolveInstanceSpacesForView(sdk, instances, VIEW_B);
    expect(first.get(instanceSpaceKey("A-1", "valhall-assets"))).toBe("valhall-assets");
    expect(sdk.instances.list).toHaveBeenCalledTimes(1);
  });
});
