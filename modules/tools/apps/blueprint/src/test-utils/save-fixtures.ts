import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import { flattenOrnateExport } from "@/ornate/ornate";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import type { FakeDms } from "./fake-dms";

export const BP = "bp-save-test";
export const FILE_REF = { space: "sp_files", externalId: "file-1.pdf" };

export const user = {
  email: "test@example.com",
  uid: "test-user-uid",
  cdfUserExternalId: "test-cdf-user",
  role: "superuser" as const,
};

export function makeService(fake: FakeDms) {
  return new BlueprintDMSService(fake.client, { ...user });
}

type AnyShape = {
  className: string;
  attrs: Record<string, unknown>;
  children: AnyShape[];
  id?: string;
};

export const rect = (id: string, attrs: Record<string, unknown> = {}): AnyShape => ({
  className: "Rect",
  attrs: { id, type: "RECT", x: 10, y: 20, width: 100, height: 50, ...attrs },
  children: [],
});

export const sheet = (id: string, file = FILE_REF): AnyShape => ({
  className: "Group",
  attrs: {
    id,
    type: "FILE_URL",
    x: 0,
    y: 0,
    width: 800,
    height: 600,
    fileReference: file,
    PDFCurrentPage: 1,
  },
  children: [],
});

export const wrapper = (fileId: string, children: AnyShape[]): AnyShape => ({
  className: "Group",
  attrs: { id: `drawings-${fileId}`, type: "GROUP", wrapsFileId: fileId, x: 0, y: 0 },
  children,
});

/** A blueprint with every kind of shape the save path treats differently. */
export function richBlueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  const ornateShapes = [
    sheet("sheet-1"),
    sheet("sheet-2", { space: "sp_files", externalId: "file-2.pdf" }),
    // Diagram box (comes from a CDF annotation of the sheet)
    rect("ann-1-shape-sheet-1", { parentFileId: "sheet-1", userGenerated: true }),
    // Plain diagram box (like "box A" on a sheet)
    rect("box-plain", { x: 400, y: 300 }),
    // Time series chip
    rect("chip-1", {
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesSpace: "sp_ts",
      parentFileId: "sheet-1",
    }),
    wrapper("sheet-1", [
      // Drawing linked to an asset, with a rule group
      rect("draw-linked", {
        userGenerated: true,
        groupId: "sheet-1",
        coreAssetExternalId: "asset-1",
        coreAssetSpace: "sp_assets",
        manualLink: "asset",
      }),
      // Plain drawing, no rule group
      rect("draw-plain", { userGenerated: true, groupId: "sheet-1", x: 200 }),
      // Locked item attached to the sheet
      rect("draw-locked", { userGenerated: true, groupId: "sheet-1", locked: true, x: 300 }),
      // Styled text
      {
        className: "Text",
        attrs: {
          id: "text-1",
          type: "TEXT",
          x: 50,
          y: 60,
          text: "Pump P-101",
          fontSize: 18,
          fontStyle: "bold italic",
          fontFamily: "Inter",
          textDecoration: "underline",
          align: "center",
          fill: "#112233",
          groupId: "sheet-1",
        },
        children: [],
      },
    ]),
  ] as unknown as BlueprintDefinition["ornateShapes"];

  return makeBlueprintDefinition({
    externalId: BP,
    name: "Save round trip",
    ornateShapes,
    ruleGroups: [
      makeRuleGroup({
        id: "rg-1",
        name: "Pressure",
        rules: [makeRule({ id: "rule-1", expression: "value > 1" })],
      }),
    ],
    ruleBundles: [],
    shapeRuleGroups: {
      "draw-linked": ["rg-1"],
      "chip-1": ["rg-1"],
    },
    ...overrides,
  });
}

export function flatIds(def: BlueprintDefinition): string[] {
  return flattenOrnateExport(def.ornateShapes ?? []).map((s) =>
    String((s as { attrs?: { id?: unknown } }).attrs?.id ?? "")
  );
}
