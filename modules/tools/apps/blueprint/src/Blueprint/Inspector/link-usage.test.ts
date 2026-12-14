import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { CogniteOrnate } from "@/ornate/ornate";
import { mountOrnateContainer } from "@/test-utils/konva-mock";

import { collectBlueprintLinkUsage, collectLinkUsage } from "./link-usage";

describe("collectLinkUsage", () => {
  let ornate: CogniteOrnate;

  const sheet = (id: string, extra: Record<string, unknown> = {}) => {
    const group = new Konva.Group({ id, type: "FILE_URL", name: "FILE_URL", ...extra });
    ornate.layers.main.add(group);
    return group;
  };
  const shape = (id: string, sheetId: string | undefined, attrs: Record<string, unknown> = {}) => {
    const rect = new Konva.Rect({
      id,
      type: "RECT",
      ...(sheetId ? { groupId: sheetId, parentFileId: sheetId } : {}),
      ...attrs,
    });
    if (sheetId) ornate.getOrCreateDrawingWrapper(sheetId).add(rect);
    else ornate.layers.main.add(rect);
    return rect;
  };

  beforeEach(() => {
    mountOrnateContainer("link-usage");
    ornate = new CogniteOrnate({ container: "#link-usage" });
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("separates assets on the selected shape's sheet from those elsewhere on the blueprint", () => {
    sheet("s1");
    sheet("s2");
    const selected = shape("selected", "s1");
    shape("a", "s1", { coreAssetExternalId: "pump-1", coreAssetSpace: "sp" });
    shape("b", "s2", { coreAssetExternalId: "pump-2", coreAssetSpace: "sp" });
    shape("c", undefined, { coreAssetExternalId: "pump-3", coreAssetSpace: "sp" });
    const usage = collectLinkUsage(ornate, selected, "asset");
    expect([...usage.onSheet]).toEqual(["sp:pump-1"]);
    expect([...usage.onBlueprint].sort()).toEqual(["sp:pump-1", "sp:pump-2", "sp:pump-3"]);
  });

  it("counts assets tagged by diagram annotations, also of sheets that are not loaded", () => {
    sheet("s1");
    const selected = shape("selected", "s1");
    const usage = collectLinkUsage(ornate, selected, "asset", [
      {
        id: "1",
        resourceType: "asset",
        x: 0,
        y: 0,
        width: 1,
        height: 1,
        metadata: { assetExternalId: "tag-1", assetSpace: "sp" },
      },
      {
        id: "2",
        resourceType: "asset",
        x: 0,
        y: 0,
        width: 1,
        height: 1,
        metadata: { assetExternalId: "tag-2" },
      },
      {
        id: "3",
        resourceType: "asset",
        x: 0,
        y: 0,
        width: 1,
        height: 1,
        metadata: { assetExternalId: "rej", status: "rejected" },
      },
      {
        id: "4",
        resourceType: "timeseries",
        x: 0,
        y: 0,
        width: 1,
        height: 1,
        metadata: { timeseriesExternalId: "ts" },
      },
    ]);
    expect([...usage.onBlueprint].sort()).toEqual([":tag-2", "sp:tag-1"]);
    expect(usage.onSheet.size).toBe(0);
  });

  it("treats another page of the same sheet as a different sheet", () => {
    sheet("s1", { PDFMaxPages: 3 });
    const selected = shape("selected", "s1", { pageNumber: 1 });
    shape("p1", "s1", { pageNumber: 1, coreAssetExternalId: "on-page", coreAssetSpace: "sp" });
    shape("p2", "s1", { pageNumber: 2, coreAssetExternalId: "other-page", coreAssetSpace: "sp" });
    const usage = collectLinkUsage(ornate, selected, "asset");
    expect([...usage.onSheet]).toEqual(["sp:on-page"]);
    expect(usage.onBlueprint.has("sp:other-page")).toBe(true);
  });

  it("reads time series links, and ignores unsaved decorations", () => {
    sheet("s1");
    const selected = shape("selected", "s1");
    shape("t", "s1", { coreTimeseriesExternalId: "ts-1", coreTimeseriesSpace: "tsp" });
    shape("badge", "s1", {
      coreTimeseriesExternalId: "ts-2",
      coreTimeseriesSpace: "tsp",
      preventSerialize: true,
    });
    shape("asset", "s1", { coreAssetExternalId: "pump-1", coreAssetSpace: "sp" });
    const usage = collectLinkUsage(ornate, selected, "timeseries");
    expect([...usage.onBlueprint]).toEqual(["tsp:ts-1"]);
    expect([...usage.onSheet]).toEqual(["tsp:ts-1"]);
  });

  it("is empty when nothing is linked yet", () => {
    const selected = shape("selected", undefined);
    expect(collectLinkUsage(ornate, selected, "asset")).toEqual({
      onSheet: new Set(),
      onBlueprint: new Set(),
    });
  });

  it("collects blueprint usage without a shape: nothing is on a sheet", () => {
    sheet("s1");
    shape("a", "s1", { coreTimeseriesExternalId: "ts-1", coreTimeseriesSpace: "sp" });
    const usage = collectBlueprintLinkUsage(ornate, "timeseries", [
      {
        id: "x",
        resourceType: "timeseries",
        metadata: { timeseriesExternalId: "ts-2", timeseriesSpace: "sp" },
      } as never,
    ]);
    expect([...usage.onBlueprint].sort()).toHaveLength(2);
    expect(usage.onSheet.size).toBe(0);
  });
});
