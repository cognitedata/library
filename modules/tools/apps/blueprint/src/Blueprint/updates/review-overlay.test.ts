import type { CogniteOrnate } from "@/ornate/ornate";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type OverlayBox, REVIEW_OVERLAY_LAYER_NAME, createReviewOverlay } from "./review-overlay";
import { createTestCanvas } from "./test-fixtures";

const box = (rowId: string, extra: Partial<OverlayBox> = {}): OverlayBox => ({
  rowId,
  kind: "added",
  role: "target",
  rect: { x: 100, y: 100, width: 50, height: 20 },
  ...extra,
});

const overlayLayer = (ornate: CogniteOrnate) =>
  ornate.stage.getLayers().find((layer) => layer.name() === REVIEW_OVERLAY_LAYER_NAME);

describe("review overlay", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    ornate = createTestCanvas("review-overlay-host");
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
    vi.clearAllMocks();
  });

  it("draws boxes on its own layer and removes the layer when cleared", () => {
    const overlay = createReviewOverlay(ornate, vi.fn());
    expect(overlayLayer(ornate)).toBeUndefined();

    overlay.setBoxes([box("a"), box("b", { kind: "assetChanged", label: "P-1 -> P-1A" })]);
    const layer = overlayLayer(ornate);
    expect(layer?.find(".updates-review-box")).toHaveLength(2);
    expect(
      layer?.find<import("konva").default.Text>(".updates-review-label").map((n) => n.text())
    ).toEqual(["P-1 -> P-1A"]);

    overlay.clear();
    expect(overlayLayer(ornate)).toBeUndefined();
    expect(ornate.stage.getLayers()).toHaveLength(Object.keys(ornate.layers).length);
  });
});
