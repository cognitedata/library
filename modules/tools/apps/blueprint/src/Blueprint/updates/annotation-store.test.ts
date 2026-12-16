import type { InstanceReference } from "@/utils/cdf/instance-reference";
import { describe, expect, it, vi } from "vitest";

import type { FetchAnnotations } from "./annotation-source";
import { createAnnotationStore } from "./annotation-store";
import { annotationFor } from "./test-fixtures";

const config = (id: string, externalId = "file.pdf"): Parameters<FetchAnnotations>[0] => ({
  id,
  type: "FILE_URL",
  fileReference: { space: "sp", externalId } as InstanceReference,
  getURLFunc: async () => "",
});

describe("annotation store", () => {
  it("remembers what a fresh read returned and hands it back as the annotations of any sheet", async () => {
    const read = vi.fn<FetchAnnotations>(async () => [
      annotationFor("page-1", { edge: "a" }),
      annotationFor("page-1", { edge: "b" }),
    ]);
    const store = createAnnotationStore(read);

    await store.fetch(config("page-1"), { fresh: true });

    expect(read).toHaveBeenCalledTimes(1);
    expect(
      store.recall({ space: "sp", externalId: "file.pdf" }, "page-2")?.map((a) => a.id)
    ).toEqual(["page-2-a", "page-2-b"]);
  });

  it("recalls nothing for a file that was only read from the cache, or never read, or aborted", async () => {
    const read = vi.fn<FetchAnnotations>(async () => [annotationFor("s", { edge: "a" })]);
    const store = createAnnotationStore(read);
    const controller = new AbortController();

    await store.fetch(config("s", "cached.pdf"), {});
    controller.abort();
    await store.fetch(config("s", "aborted.pdf"), { fresh: true, signal: controller.signal });

    expect(store.recall({ space: "sp", externalId: "cached.pdf" }, "s")).toBeUndefined();
    expect(store.recall({ space: "sp", externalId: "aborted.pdf" }, "s")).toBeUndefined();
    expect(store.recall({ space: "sp", externalId: "never.pdf" }, "s")).toBeUndefined();
  });

  it("does not remember a failed read, and keeps the earlier one", async () => {
    const read = vi
      .fn<FetchAnnotations>()
      .mockResolvedValueOnce([annotationFor("s", { edge: "a" })])
      .mockRejectedValueOnce(new Error("boom"));
    const store = createAnnotationStore(read);
    await store.fetch(config("s"), { fresh: true });

    await expect(store.fetch(config("s"), { fresh: true })).rejects.toThrow("boom");

    expect(store.recall({ space: "sp", externalId: "file.pdf" }, "s")?.map((a) => a.id)).toEqual([
      "s-a",
    ]);
  });
});
