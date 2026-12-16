import { createMockOrnateViewer, konvaMouseEvent } from "@/test-utils/konva-mock";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ListTool } from "./list-tool";

describe("ListTool", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("exposes LIST tool metadata", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new ListTool(ornate);
    expect(tool.name).toBe("LIST");
  });

  it("adds allowed shape types on mouse up and notifies listeners", () => {
    const { ornate, emitSaveEvent } = createMockOrnateViewer();
    const tool = new ListTool(ornate);
    const onUpdate = vi.fn();
    tool.setListUpdateFunc(onUpdate);

    tool.onMouseUp(konvaMouseEvent({ nodeId: "rect-1", attrs: { type: "RECT" } }));

    expect(tool.listItems).toHaveLength(1);
    expect(tool.listItems[0]).toMatchObject({ order: 1, shapeId: "rect-1" });
    expect(onUpdate).toHaveBeenCalledWith(tool.listItems);
    expect(emitSaveEvent).toHaveBeenCalled();
  });

  it("ignores disallowed shape types", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new ListTool(ornate);
    const onUpdate = vi.fn();
    tool.setListUpdateFunc(onUpdate);

    tool.onMouseUp(konvaMouseEvent({ attrs: { type: "LINE" } }));

    expect(tool.listItems).toHaveLength(0);
    expect(onUpdate).not.toHaveBeenCalled();
  });

  it("replaces list items via setListItems", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new ListTool(ornate);
    tool.setListItems([{ order: 1, shapeId: "a" }]);
    expect(tool.listItems).toEqual([{ order: 1, shapeId: "a" }]);
  });

  it("onListAdd does not throw when no onListUpdate is set", () => {
    const { ornate } = createMockOrnateViewer();
    const tool = new ListTool(ornate);
    expect(() => tool.onListAdd("shape-1")).not.toThrow();
    expect(tool.listItems).toHaveLength(1);
  });
});
