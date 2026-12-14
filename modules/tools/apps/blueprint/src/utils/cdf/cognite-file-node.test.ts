import { createMockCogniteClient } from "@/test-utils/mockClient";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  COGNITE_FILE_SOURCE,
  type WritableCogniteFileProperties,
  uploadCogniteFileContent,
  upsertCogniteFileNode,
} from "./cognite-file-node";

const node = { space: "sp", externalId: "file-1" };

afterEach(() => vi.unstubAllGlobals());

describe("upsertCogniteFileNode", () => {
  it("writes only writable properties, even when handed values read back from CDF", async () => {
    const client = createMockCogniteClient();
    const readBack = {
      name: "a.pdf",
      mimeType: "application/pdf",
      description: undefined,
      isUploaded: true,
      uploadedTime: "2026-01-01T00:00:00.000Z",
      path: [],
      root: { space: "sp", externalId: "root" },
      pathLastUpdatedTime: "2026-01-01T00:00:00.000Z",
    } as unknown as WritableCogniteFileProperties;

    await upsertCogniteFileNode(client, node, readBack, {
      autoCreateDirectRelations: false,
      extraSources: [
        {
          source: { type: "view", space: "sp", externalId: "Other", version: "v1" },
          properties: { a: 1 },
        },
      ],
    });

    expect(client.instances.upsert).toHaveBeenCalledWith({
      autoCreateDirectRelations: false,
      items: [
        {
          instanceType: "node",
          ...node,
          sources: [
            {
              source: COGNITE_FILE_SOURCE,
              properties: { name: "a.pdf", mimeType: "application/pdf" },
            },
            {
              source: { type: "view", space: "sp", externalId: "Other", version: "v1" },
              properties: { a: 1 },
            },
          ],
        },
      ],
    });
  });

  it("refuses a cdf_cdm source passed around the property filter", () => {
    const client = createMockCogniteClient();
    expect(() =>
      upsertCogniteFileNode(
        client,
        node,
        { name: "a" },
        {
          extraSources: [{ source: COGNITE_FILE_SOURCE, properties: { isUploaded: true } }],
        }
      )
    ).toThrow();
    expect(client.instances.upsert).not.toHaveBeenCalled();
  });
});

describe("uploadCogniteFileContent", () => {
  it("asks for the upload link by instanceId and PUTs the content", async () => {
    const post = vi.fn().mockResolvedValue({ data: { items: [{ uploadUrl: "https://u" }] } });
    const client = createMockCogniteClient({ project: "p", post } as never);
    const put = vi.fn().mockResolvedValue({ ok: true, status: 200 });
    vi.stubGlobal("fetch", put);
    let retried = 0;
    const retry = <T>(work: () => Promise<T>) => {
      retried++;
      return work();
    };

    await uploadCogniteFileContent(client, node, "hello", "text/plain", retry);

    expect(retried).toBe(1);
    expect(post).toHaveBeenCalledWith("/api/v1/projects/p/files/uploadlink", {
      data: { items: [{ instanceId: node }] },
    });
    expect(put).toHaveBeenCalledWith(
      "https://u",
      expect.objectContaining({ method: "PUT", headers: { "Content-Type": "text/plain" } })
    );
  });

  it("fails with the HTTP status when the PUT is refused", async () => {
    const post = vi.fn().mockResolvedValue({ data: { items: [{ uploadUrl: "https://u" }] } });
    const client = createMockCogniteClient({ project: "p", post } as never);
    vi.stubGlobal("fetch", vi.fn().mockResolvedValue({ ok: false, status: 403 }));

    await expect(uploadCogniteFileContent(client, node, "x", "text/plain")).rejects.toMatchObject({
      status: 403,
    });
  });

  it("fails when no upload link comes back", async () => {
    const post = vi.fn().mockResolvedValue({ data: { items: [] } });
    const client = createMockCogniteClient({ project: "p", post } as never);
    await expect(uploadCogniteFileContent(client, node, "x", "text/plain")).rejects.toThrow(
      "No upload link"
    );
  });
});
