import { drawingWrapperId } from "@/ornate/drawing-wrapper";
import { describe, expect, it } from "vitest";
import {
  DMS_MAX_EXTERNAL_ID_LEN,
  MAX_CANVAS_SHAPE_EXTERNAL_ID_LEN,
  buildCanvasShapeAttributeDmsExternalId,
  buildCanvasShapeDmsExternalId,
  clampBlueprintNodeExternalId,
} from "./blueprint-dms-external-ids";

describe("blueprint-dms-external-ids", () => {
  it("keeps short canvas shape external ids unchanged", async () => {
    const bp = "6cbbbfe6-2d8f-4b37-9696-8fadf86edd7c";
    const ornate = "short-shape-id";
    const id = await buildCanvasShapeDmsExternalId(bp, ornate);
    expect(id).toBe(`${bp}_shape_${ornate}`);
    expect(id.length).toBeLessThanOrEqual(MAX_CANVAS_SHAPE_EXTERNAL_ID_LEN);
  });

  it("shortens long ornate shape ids deterministically", async () => {
    const bp = "6cbbbfe6-2d8f-4b37-9696-8fadf86edd7c";
    const ornate =
      "6b75ea34-40d2-438f-a702-9a01e5e7b25d-sp_downstream_file_instance:068 - HSK-KHF SFD_Gray.pdf:sp_downstream_tag_instance_v4:tag:HSK:KHF:KHF-PI0001B:KHF-PI0001B:01e6ab1802-shape";
    const a = await buildCanvasShapeDmsExternalId(bp, ornate);
    const b = await buildCanvasShapeDmsExternalId(bp, ornate);
    expect(a).toBe(b);
    expect(a.length).toBeLessThanOrEqual(DMS_MAX_EXTERNAL_ID_LEN);
    expect(a.startsWith(`${bp}_shape_`)).toBe(true);
  });

  it("keeps attribute external id under limit when shape id is long", async () => {
    const bp = "6cbbbfe6-2d8f-4b37-9696-8fadf86edd7c";
    const ornate =
      "6b75ea34-40d2-438f-a702-9a01e5e7b25d-sp_downstream_file_instance:068 - HSK-KHF SFD_Gray.pdf:sp_downstream_tag_instance_v4:tag:HSK:KHF:KHF-PI0001B:KHF-PI0001B:01e6ab1802-shape";
    const shapeExt = await buildCanvasShapeDmsExternalId(bp, ornate);
    const attrId = "2abbad73-b729-4bb7-9508-b7a181341c05";
    const attrExt = await buildCanvasShapeAttributeDmsExternalId(shapeExt, attrId);
    expect(attrExt.length).toBeLessThanOrEqual(DMS_MAX_EXTERNAL_ID_LEN);
  });

  it("clamps smart-tag-style ids when over limit", async () => {
    const preferred = `${"a".repeat(120)}_tag_${"b".repeat(150)}`;
    const clamped = await clampBlueprintNodeExternalId(preferred, preferred);
    expect(clamped.length).toBeLessThanOrEqual(DMS_MAX_EXTERNAL_ID_LEN);
  });

  it("gives a document and its drawing wrapper different external ids", async () => {
    const bp = "6cbbbfe6-2d8f-4b37-9696-8fadf86edd7c";
    const docId = "5f0a2f3e-0b55-4d6f-8a7b-2d1d6f5b9c11";
    const doc = await buildCanvasShapeDmsExternalId(bp, docId);
    const wrapper = await buildCanvasShapeDmsExternalId(bp, drawingWrapperId(docId));
    expect(wrapper).not.toBe(doc);
  });
});
