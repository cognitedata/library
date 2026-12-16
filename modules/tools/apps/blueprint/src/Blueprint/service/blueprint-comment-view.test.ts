import { createMockCogniteClient } from "@/test-utils/mockClient";
import { BLUEPRINT_COMMENT_VIEW, BLUEPRINT_COMMENT_VIEW_V4 } from "@/utils/cdf/blueprint-views";
import { describe, expect, it, vi } from "vitest";
import { isCommentViewV4Deployed, resolveCommentView } from "./blueprint-comment-view";

function clientWithViews(retrieve: () => Promise<unknown>) {
  const client = createMockCogniteClient();
  vi.mocked(client.views.retrieve).mockImplementation(retrieve as never);
  return client;
}

describe("isCommentViewV4Deployed", () => {
  it("is true when BlueprintComment v4 exists, and reads it once per client", async () => {
    const client = clientWithViews(async () => ({ items: [{ ...BLUEPRINT_COMMENT_VIEW_V4 }] }));

    expect(await isCommentViewV4Deployed(client)).toBe(true);
    expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW_V4);
    expect(client.views.retrieve).toHaveBeenCalledTimes(1);
    expect(client.views.retrieve).toHaveBeenCalledWith([
      { space: "sp_blueprint_datamodel", externalId: "BlueprintComment", version: "v4" },
    ]);
  });

  it("falls back to v3 when v4 is not deployed", async () => {
    const client = clientWithViews(async () => ({ items: [{ ...BLUEPRINT_COMMENT_VIEW }] }));

    expect(await isCommentViewV4Deployed(client)).toBe(false);
    expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW);
  });

  it("falls back to v3 after a failed read, but does not remember the failure", async () => {
    vi.useFakeTimers();
    try {
      const retrieve = vi
        .fn<() => Promise<unknown>>()
        .mockRejectedValueOnce(Object.assign(new Error("slow down"), { status: 429 }))
        .mockResolvedValue({ items: [{ ...BLUEPRINT_COMMENT_VIEW_V4 }] });
      const client = clientWithViews(retrieve);

      expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW);
      // Right after a failure the probe is not hammered.
      expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW);
      expect(retrieve).toHaveBeenCalledTimes(1);

      await vi.advanceTimersByTimeAsync(20_000);
      expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW_V4);
      expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW_V4);
      expect(retrieve).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("remembers a 404 as not deployed", async () => {
    const retrieve = vi
      .fn<() => Promise<unknown>>()
      .mockRejectedValue(Object.assign(new Error("not found"), { status: 404 }));
    const client = clientWithViews(retrieve);

    expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW);
    expect(await resolveCommentView(client)).toBe(BLUEPRINT_COMMENT_VIEW);
    expect(retrieve).toHaveBeenCalledTimes(1);
  });

  it("remembers an empty answer as not deployed", async () => {
    const retrieve = vi.fn<() => Promise<unknown>>().mockResolvedValue({ items: [] });
    const client = clientWithViews(retrieve);

    expect(await isCommentViewV4Deployed(client)).toBe(false);
    expect(await isCommentViewV4Deployed(client)).toBe(false);
    expect(retrieve).toHaveBeenCalledTimes(1);
  });
});
