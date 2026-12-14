import { describe, expect, it } from "vitest";

import {
  buildBackgroundFileByIdMap,
  cogniteFileIdCandidatesFromDisplayName,
  resolveOrnateFileReference,
  resolveOrnateFileReferenceByDisplayName,
  resolveOrnateFileReferenceFromDisplayName,
} from "./resolve-ornate-file-reference";

describe("resolveOrnateFileReference", () => {
  const bgMap = buildBackgroundFileByIdMap([
    {
      externalId: "bp_bgfile_doc-1",
      space: "sp_blueprint_datamodel",
      fileExternalId: "doc-1",
      instanceSpace: "cdf_cdm",
      x: 0,
      y: 0,
      width: 100,
      height: 100,
    },
  ]);

  it("resolves BackgroundFile direct relation via loaded background map", () => {
    const resolved = resolveOrnateFileReference(
      { space: "sp_blueprint_datamodel", externalId: "bp_bgfile_doc-1" },
      bgMap
    );
    expect(resolved).toEqual({
      externalId: "doc-1",
      space: "cdf_cdm",
      view: {
        space: "cdf_cdm",
        externalId: "CogniteFile",
        version: "v1",
      },
      resourceType: "file",
    });
  });

  it("parses Cognite file id from BackgroundFile node externalId when map miss", () => {
    const resolved = resolveOrnateFileReference(
      { space: "sp_blueprint_datamodel", externalId: "myBlueprint_bgfile_legacy-pdf" },
      new Map()
    );
    expect(resolved?.externalId).toBe("legacy-pdf");
    expect(resolved?.space).toBe("cdf_cdm");
  });

  it("passes through CogniteFile instance references", () => {
    const resolved = resolveOrnateFileReference(
      {
        externalId: "doc-2",
        space: "cdf_cdm",
        view: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
      },
      bgMap
    );
    expect(resolved?.externalId).toBe("doc-2");
    expect(resolved?.view.externalId).toBe("CogniteFile");
  });

  it("returns undefined for unresolved blueprint-space refs", () => {
    expect(
      resolveOrnateFileReference(
        { space: "sp_blueprint_datamodel", externalId: "unknown-bg-node" },
        bgMap
      )
    ).toBeUndefined();
  });
});

describe("resolveOrnateFileReferenceByDisplayName", () => {
  const backgroundFiles = [
    {
      externalId: "bp_bgfile_PS8-SFD.pdf",
      space: "sp_blueprint_datamodel",
      fileExternalId: "PS8-SFD.pdf",
      instanceSpace: "cdf_cdm",
      x: 0,
      y: 0,
      width: 100,
      height: 100,
    },
  ];

  it("matches display fileName to BackgroundFile.fileExternalId", () => {
    const resolved = resolveOrnateFileReferenceByDisplayName("PS8-SFD.pdf", backgroundFiles);
    expect(resolved?.externalId).toBe("PS8-SFD.pdf");
    expect(resolved?.space).toBe("cdf_cdm");
  });
});

describe("resolveOrnateFileReferenceFromDisplayName", () => {
  it("returns undefined when no BackgroundFile matches displayName — no speculative cdf_cdm guess", () => {
    // Speculative { space: cdf_cdm, externalId: fileName } fallback was removed:
    // classic CDF files are not DM instances in cdf_cdm and always 400 on getDownloadUrls.
    const resolved = resolveOrnateFileReferenceFromDisplayName("PS8-SFD.pdf", []);
    expect(resolved).toBeUndefined();
  });

  it("resolves via BackgroundFile when displayName matches fileExternalId", () => {
    const backgroundFiles = [
      {
        externalId: "bp_bgfile_PS8-SFD.pdf",
        space: "sp_blueprint_datamodel",
        fileExternalId: "PS8-SFD.pdf",
        instanceSpace: "cdf_cdm",
        x: 0,
        y: 0,
        width: 100,
        height: 100,
      },
    ];
    const resolved = resolveOrnateFileReferenceFromDisplayName("PS8-SFD.pdf", backgroundFiles);
    expect(resolved?.externalId).toBe("PS8-SFD.pdf");
    expect(resolved?.space).toBe("cdf_cdm");
  });

  it("generates pdf and non-pdf id candidates", () => {
    expect(cogniteFileIdCandidatesFromDisplayName("PS8-SFD.pdf")).toEqual(
      expect.arrayContaining(["PS8-SFD.pdf", "PS8-SFD"])
    );
  });
});
