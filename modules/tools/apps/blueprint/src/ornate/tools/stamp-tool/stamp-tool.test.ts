import type Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createMockOrnateViewer } from "@/test-utils/konva-mock";

import { StampTool } from "./stamp-tool";

describe("StampTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("exposes stamp tool metadata", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new StampTool(ornate);
    expect(tool.name).toBe("STAMP");
    expect(tool.cursor).toBe("crosshair");
  });

  it("centers stamp position on pointer", () => {
    const { ornate, stage } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 100, y: 80 });
    const tool = new StampTool(ornate);
    tool.imageSize = [40, 20];

    expect(tool.getStampPosition()).toEqual({ x: 80, y: 70 });
  });

  it("returns origin when pointer position is missing", () => {
    const { ornate, stage } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue(null);
    const tool = new StampTool(ornate);
    expect(tool.getStampPosition()).toEqual({ x: 0, y: 0 });
  });

  it("destroys preview node on onDestroy", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new StampTool(ornate);
    const destroy = vi.fn();
    tool.previewNode = { destroy } as unknown as Konva.Node;
    tool.onDestroy();
    expect(destroy).toHaveBeenCalled();
    expect(tool.previewNode).toBeNull();
  });

  it("onMouseMove repositions previewNode when set", () => {
    const { ornate, stage } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 60, y: 40 });
    const tool = new StampTool(ornate);
    tool.imageSize = [20, 10];
    const xFn = vi.fn();
    const yFn = vi.fn();
    tool.previewNode = { x: xFn, y: yFn } as unknown as Konva.Node;
    tool.onMouseMove();
    expect(xFn).toHaveBeenCalledWith(50);
    expect(yFn).toHaveBeenCalledWith(35);
  });

  it("onMouseMove does nothing when previewNode is null", () => {
    const { ornate, stage } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 60, y: 40 });
    const tool = new StampTool(ornate);
    tool.previewNode = null;
    expect(() => tool.onMouseMove()).not.toThrow();
  });

  it("adds stamp shape on mouse up", () => {
    const { ornate, stage, addShape } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 50, y: 50 });
    vi.spyOn(stage, "findOne").mockReturnValue(undefined);

    const tool = new StampTool(ornate);
    tool.imageURL = "https://example.com/stamp.png";
    tool.imageSize = [20, 20];
    tool.previewNode = { show: vi.fn(), hide: vi.fn() } as unknown as Konva.Node;

    tool.onMouseUp({
      target: { attrs: {} },
      evt: {} as MouseEvent,
    } as never);

    expect(addShape).toHaveBeenCalledTimes(1);
  });

  it("is never left drawing after a stamp, so shortcuts and lock checks keep working", () => {
    const { ornate, stage } = createMockOrnateViewer();
    vi.spyOn(stage, "getRelativePointerPosition").mockReturnValue({ x: 50, y: 50 });
    const tool = new StampTool(ornate);
    tool.onMouseUp({ target: { attrs: {} }, evt: {} as MouseEvent } as never);
    expect((tool as { isDrawing?: boolean }).isDrawing).not.toBe(true);
  });
});
