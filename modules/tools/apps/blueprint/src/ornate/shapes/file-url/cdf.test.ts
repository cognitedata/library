import { getFileFromCDF } from "@/ornate/shapes/file-url/cdf";
import type { OrnateFileURLConfig } from "@/ornate/shapes/file-url/file-url";
import type { CogniteClient } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";

const FILE_VIEW = { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" };

function baseConfig(over: Partial<OrnateFileURLConfig> = {}): OrnateFileURLConfig {
  return {
    type: "FILE_URL",
    id: "f-shape",
    getURLFunc: vi.fn().mockResolvedValue(""),
    ...over,
  } as OrnateFileURLConfig;
}

describe("getFileFromCDF", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("throws when fileReference is missing or space is empty", async () => {
    const sdk = { files: { getDownloadUrls: vi.fn() } } as unknown as CogniteClient;
    await expect(getFileFromCDF(sdk)(baseConfig({ fileReference: undefined }))).rejects.toThrow(
      /space and externalId/
    );

    await expect(
      getFileFromCDF(sdk)(
        baseConfig({ fileReference: { externalId: "ext", space: "", view: FILE_VIEW } })
      )
    ).rejects.toThrow(/space and externalId/);
  });

  it("downloads file bytes on success", async () => {
    const fileBytes = new Uint8Array([0x25, 0x50, 0x44, 0x46]).buffer;
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue({ ok: true, arrayBuffer: async () => fileBytes })
    );
    const sdk = {
      files: {
        getDownloadUrls: vi.fn().mockResolvedValue([{ downloadUrl: "https://cdf/file.bin" }]),
      },
    } as unknown as CogniteClient;

    const result = await getFileFromCDF(sdk)(
      baseConfig({ fileReference: { externalId: "ext-1", space: "sp-1", view: FILE_VIEW } })
    );
    expect(result).toBeInstanceOf(ArrayBuffer);
    expect((result as ArrayBuffer).byteLength).toBe(4);
  });
});
