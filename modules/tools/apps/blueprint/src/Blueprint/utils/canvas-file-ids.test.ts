import { describe, expect, it } from "vitest";
import { collectCanvasFileExternalIds } from "./canvas-file-ids";

describe("collectCanvasFileExternalIds", () => {
  it("collects externalIds from FILE_URL shapes", () => {
    const ids = collectCanvasFileExternalIds([
      {
        attrs: {
          id: "file-1",
          type: "FILE_URL",
          fileReference: { externalId: "doc-1" },
        },
      },
      {
        attrs: {
          id: "rect-1",
          type: "RECT",
          fileReference: { externalId: "ignored" },
        },
      },
      {
        attrs: {
          id: "file-2",
          type: "FILE_URL",
          fileReference: { externalId: " doc-2 " },
        },
        children: [
          {
            attrs: {
              id: "file-nested",
              type: "FILE_URL",
              fileReference: { externalId: "nested-doc" },
            },
          },
        ],
      },
    ] as never);
    expect([...ids].sort()).toEqual(["doc-1", "doc-2", "nested-doc"]);
  });

  it("returns empty set for undefined source", () => {
    expect(collectCanvasFileExternalIds(undefined).size).toBe(0);
  });
});
