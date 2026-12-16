import { BLUEPRINT_SPACE } from "./blueprint-views";
import { getCogniteFileView } from "./cdm-views";
import { migrateFileReference, migrateOrnateShapesFileReferences } from "./migration-helpers";

describe("migration-helpers", () => {
  describe("migrateFileReference", () => {
    it("returns reference unchanged when already in new format", () => {
      const ref = {
        externalId: "file-1",
        space: "cdf_cdm",
        view: getCogniteFileView(),
        id: "1",
        resourceType: "file" as const,
      };
      expect(migrateFileReference(ref)).toBe(ref);
    });

    it("defaults space to BLUEPRINT_SPACE for legacy refs without space", () => {
      const migrated = migrateFileReference({ externalId: "legacy-file" });
      expect(migrated).toEqual({
        externalId: "legacy-file",
        space: BLUEPRINT_SPACE,
        view: {
          space: getCogniteFileView().space,
          externalId: getCogniteFileView().externalId,
          version: getCogniteFileView().version,
        },
        id: undefined,
        resourceType: "file",
      });
    });

    it("preserves explicit legacy space", () => {
      const migrated = migrateFileReference({
        externalId: "file-2",
        space: "cdf_cdm",
        id: 42,
      });
      expect(migrated.space).toBe("cdf_cdm");
      expect(migrated.id).toBe(42);
    });
  });

  describe("migrateOrnateShapesFileReferences", () => {
    it("returns empty array for non-array input", () => {
      expect(migrateOrnateShapesFileReferences(null as unknown as [])).toEqual([]);
    });

    it("migrates FILE_URL shape fileReference only", () => {
      const shapes = [
        {
          attrs: {
            type: "FILE_URL",
            fileReference: { externalId: "f1" },
          },
        },
        { attrs: { type: "RECT", fileReference: { externalId: "ignored" } } },
        { attrs: { type: "FILE_URL" } },
      ];

      const migrated = migrateOrnateShapesFileReferences(shapes);

      expect(migrated[0]?.attrs?.fileReference?.space).toBe(BLUEPRINT_SPACE);
      expect(migrated[1]).toBe(shapes[1]);
      expect(migrated[2]).toBe(shapes[2]);
    });
  });
});
