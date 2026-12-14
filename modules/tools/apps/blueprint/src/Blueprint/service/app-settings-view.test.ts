import { createMockCogniteClient } from "@/test-utils/mockClient";
import { APP_SETTINGS_VIEW, APP_SETTINGS_VIEW_V3 } from "@/utils/cdf/blueprint-views";
import { describe, expect, it, vi } from "vitest";
import { isAppSettingsViewV3Deployed, resolveAppSettingsView } from "./app-settings-view";

describe("resolveAppSettingsView", () => {
  it("uses AppSettings v3 when it is deployed", async () => {
    const client = createMockCogniteClient();
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [{ ...APP_SETTINGS_VIEW_V3 }],
    } as never);

    expect(await isAppSettingsViewV3Deployed(client)).toBe(true);
    expect(await resolveAppSettingsView(client)).toBe(APP_SETTINGS_VIEW_V3);
    expect(client.views.retrieve).toHaveBeenCalledTimes(1);
    expect(client.views.retrieve).toHaveBeenCalledWith([
      { space: "sp_blueprint_datamodel", externalId: "AppSettings", version: "v3" },
    ]);
  });

  it("uses AppSettings v2 when v3 is not deployed", async () => {
    const client = createMockCogniteClient();
    vi.mocked(client.views.retrieve).mockResolvedValue({ items: [] } as never);

    expect(await resolveAppSettingsView(client)).toBe(APP_SETTINGS_VIEW);
  });

  it("uses AppSettings v2 when the check fails", async () => {
    const client = createMockCogniteClient();
    vi.mocked(client.views.retrieve).mockRejectedValue(
      Object.assign(new Error("forbidden"), { status: 403 })
    );

    expect(await resolveAppSettingsView(client)).toBe(APP_SETTINGS_VIEW);
  });
});
