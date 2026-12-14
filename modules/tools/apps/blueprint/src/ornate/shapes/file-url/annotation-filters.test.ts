import { describe, expect, it } from "vitest";

import {
  excludeFileLinkAnnotations,
  filterAnnotationsForDiagramDisplay,
  isFileLinkAnnotation,
} from "./annotation-filters";
import type { OrnateFileAnnotation } from "./types";

function annotation(
  over: Partial<OrnateFileAnnotation> & Pick<OrnateFileAnnotation, "resourceType">
): OrnateFileAnnotation {
  return {
    id: "ann-1",
    x: 0.1,
    y: 0.1,
    width: 0.1,
    height: 0.1,
    metadata: {},
    ...over,
  };
}

describe("annotation-filters", () => {
  it("identifies DMS FileLink annotations by resourceType", () => {
    expect(
      isFileLinkAnnotation(
        annotation({
          resourceType: "File",
          metadata: { fileExternalId: "linked-doc", fileSpace: "cdf_cdm" },
        })
      )
    ).toBe(true);
  });

  it("identifies file links by fileExternalId even when resourceType is unknown", () => {
    expect(
      isFileLinkAnnotation(
        annotation({
          resourceType: "Unknown",
          metadata: { fileExternalId: "linked-doc" },
        })
      )
    ).toBe(true);
  });

  it("does not treat asset annotations as file links", () => {
    expect(
      isFileLinkAnnotation(
        annotation({
          resourceType: "Asset",
          metadata: { assetExternalId: "pump-1", assetSpace: "cdf_cdm" },
        })
      )
    ).toBe(false);
  });

  it("excludes file links from mixed annotation lists", () => {
    const mixed = [
      annotation({
        resourceType: "Asset",
        metadata: { assetExternalId: "pump-1" },
      }),
      annotation({
        resourceType: "File",
        metadata: { fileExternalId: "manual-1" },
      }),
      annotation({
        resourceType: "TimeSeries",
        metadata: { timeseriesExternalId: "ts-1" },
      }),
    ];

    const result = excludeFileLinkAnnotations(mixed);

    expect(result).toHaveLength(2);
    expect(result.map((a) => a.resourceType)).toEqual(["Asset", "TimeSeries"]);
  });

  it("treats timeseries annotations as non-file links", () => {
    expect(
      isFileLinkAnnotation(
        annotation({
          resourceType: "TimeSeries",
          metadata: { timeseriesExternalId: "ts-1" },
        })
      )
    ).toBe(false);
  });

  it("rejects unknown resource types from diagram display", () => {
    expect(
      filterAnnotationsForDiagramDisplay([
        annotation({
          resourceType: "Unknown",
          metadata: { assetExternalId: "maybe-asset" },
        }),
      ])
    ).toHaveLength(0);
  });

  it("rejects assets missing externalId from diagram display", () => {
    expect(
      filterAnnotationsForDiagramDisplay([
        annotation({
          resourceType: "Asset",
          metadata: { assetSpace: "sp_assets" },
        }),
      ])
    ).toHaveLength(0);
  });

  it("filterAnnotationsForDiagramDisplay keeps only linked assets", () => {
    const mixed = [
      annotation({
        resourceType: "Asset",
        metadata: { assetExternalId: "pump-1", assetSpace: "sp_assets" },
      }),
      annotation({
        resourceType: "File",
        metadata: { fileExternalId: "manual-1" },
      }),
      annotation({
        resourceType: "Unknown",
        metadata: {},
      }),
      annotation({
        resourceType: "Asset",
        metadata: { status: "rejected", assetExternalId: "bad" },
      }),
    ];

    const result = filterAnnotationsForDiagramDisplay(mixed);

    expect(result).toHaveLength(1);
    expect(result[0].metadata.assetExternalId).toBe("pump-1");
  });
});
