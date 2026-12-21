import { mountOrnateContainer } from "@/test-utils/konva-mock";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { CogniteOrnate } from "./ornate";
import {
  type ParkedRasterEntry,
  buildParkedRasterKey,
  getParkedRasterCountForTesting,
  parkRaster,
} from "./shapes/file-url/parked-raster-cache";

const parkedEntry = (): ParkedRasterEntry => ({
  image: document.createElement("canvas"),
  rasterWidth: 100,
  rasterHeight: 100,
  pageUnscaledW: 100,
  pageUnscaledH: 100,
  pdfMaxPages: 1,
});

describe("CogniteOrnate", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => mountOrnateContainer("ornate-core-test"));

  afterEach(() => {
    ornate?.destroy();
    document.body.innerHTML = "";
  });

  it("throws when container element is missing", () => {
    expect(() => new CogniteOrnate({ container: "#missing-host" })).toThrow(
      "Failed to get HTML element"
    );
  });

  it("initializes stage, layers, and default HAND tool and switches tools", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    expect(ornate.stage).toBeInstanceOf(Konva.Stage);
    expect(ornate.activeTool?.name).toBe("HAND");

    ornate.setActiveTool("RECT");
    expect(ornate.activeTool?.name).toBe("RECT");
    ornate.setActiveTool("SELECT");
    expect(ornate.activeTool?.name).toBe("SELECT");
  });

  it("destroy leaves no parked raster behind", () => {
    ornate = new CogniteOrnate({ container: "#ornate-core-test" });
    parkRaster(buildParkedRasterKey("sp", "earlier", 1), parkedEntry());
    ornate.destroy();
    expect(getParkedRasterCountForTesting()).toBe(0);
  });
});
