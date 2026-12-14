/**
 * [REGRESSION] resolveAssetInstanceSpacesViaViewList always resolves all asset spaces
 *
 * History:
 * - `assetLinkedRefNeedsSpaceResolution` gate skipped space resolution for shapes carrying
 *   legacy coreAssetSpace values (e.g. "sp_enterprise_read_only") after white-label
 *   app.json migration changed assetViewCfg.space from that value to "cdf_cdm".
 * - Shapes bypassed resolution → instances.retrieve used wrong space → assetWithBindings: 0.
 * - Fix: gate removed; all asset externalIds always passed to resolveAssetInstanceSpacesViaViewList.
 *   (2026-07-08)
 *
 * LOCK: resolveAssetInstanceSpacesViaViewList MUST:
 *   1. Return the actual instance space from the DMS response, NOT the view space
 *   2. Prefer a non-view-space entry when multiple spaces are returned for the same externalId
 *   3. Return an empty map (not throw) when the SDK call fails
 *   4. Handle empty input without calling the SDK
 *
 * IMPORTANT: tests import the real function — do NOT re-implement the logic inline.
 */

import { resolveAssetInstanceSpacesViaViewList } from "@/utils/cdf/cdm-helpers";
import { describe, expect, it, vi } from "vitest";

const VIEW = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };

describe("resolveAssetInstanceSpacesViaViewList", () => {
  it("returns empty map for empty externalIds input without calling SDK", async () => {
    const mockSdk = { instances: { list: vi.fn() } } as any;

    const result = await resolveAssetInstanceSpacesViaViewList(mockSdk, [], VIEW);

    expect(result.size).toBe(0);
    expect(mockSdk.instances.list).not.toHaveBeenCalled();
  });

  it("maps externalId to instance space from DMS response", async () => {
    const mockSdk = {
      instances: {
        list: vi.fn().mockResolvedValue({
          items: [
            { externalId: "asset-1", space: "domain_asset_site_a" },
            { externalId: "asset-2", space: "domain_asset_beatrice" },
          ],
        }),
      },
    } as any;

    const result = await resolveAssetInstanceSpacesViaViewList(
      mockSdk,
      ["asset-1", "asset-2"],
      VIEW
    );

    expect(result.get("asset-1")).toBe("domain_asset_site_a");
    expect(result.get("asset-2")).toBe("domain_asset_beatrice");
  });

  it("prefers non-view-space candidate over view-space when multiple items share externalId", async () => {
    // DMS may return multiple entries (different spaces) for the same externalId.
    // The non-view-space entry is the actual instance space — prefer it.
    const mockSdk = {
      instances: {
        list: vi.fn().mockResolvedValue({
          items: [
            { externalId: "asset-1", space: "cdf_cdm" }, // view space — should lose
            { externalId: "asset-1", space: "domain_asset_x" }, // instance space — should win
          ],
        }),
      },
    } as any;

    const result = await resolveAssetInstanceSpacesViaViewList(mockSdk, ["asset-1"], VIEW);

    expect(result.get("asset-1")).toBe("domain_asset_x");
  });

  it("returns empty map and does not throw when SDK call rejects", async () => {
    const mockSdk = {
      instances: {
        list: vi.fn().mockRejectedValue(new Error("403: Unauthorized")),
      },
    } as any;

    const result = await resolveAssetInstanceSpacesViaViewList(mockSdk, ["asset-1"], VIEW);

    expect(result.size).toBe(0);
  });

  it("deduplicated externalIds — sends only unique ids to SDK", async () => {
    const mockSdk = {
      instances: {
        list: vi.fn().mockResolvedValue({
          items: [{ externalId: "asset-1", space: "domain_x" }],
        }),
      },
    } as any;

    await resolveAssetInstanceSpacesViaViewList(mockSdk, ["asset-1", "asset-1", "asset-1"], VIEW);

    const callArgs = mockSdk.instances.list.mock.calls[0][0];
    const sentValues: string[] = callArgs.filter.in.values;
    expect(sentValues.filter((v: string) => v === "asset-1")).toHaveLength(1);
  });
});
