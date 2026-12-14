import { selectedShapesAtom } from "@/ornate/state";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithoutProviders } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import Konva from "konva";
import { RecoilRoot } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { CogniteOrnate } from "../../../ornate";
import { ContextMenu } from "./context-menu";

describe("Ornate ContextMenu", () => {
  let ornate: CogniteOrnate;

  beforeEach(() => {
    mountOrnateContainer("ctx-menu-test");
    ornate = new CogniteOrnate({ container: "#ctx-menu-test" });
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("returns null when no nodes are selected", () => {
    const { container } = renderWithoutProviders(
      <RecoilRoot>
        <ContextMenu instance={ornate} />
      </RecoilRoot>
    );
    expect(container.querySelector(".ornate-context-menu")).toBeNull();
  });

  it("renders toolbar when FILE_URL node is selected", () => {
    const fileGroup = new Konva.Group({
      id: "ctx-file-1",
      type: "FILE_URL",
      name: "FILE_URL",
      width: 120,
      height: 80,
    });
    ornate.layers.main.add(fileGroup);
    ornate.transformer.setSelectedNodes([fileGroup as never]);

    const { container } = renderWithoutProviders(
      <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, [fileGroup])}>
        <ContextMenu instance={ornate} />
      </RecoilRoot>
    );

    expect(container.querySelector(".ornate-context-menu")).not.toBeNull();
  });

  it("does not render when visible is false", () => {
    const node = new Konva.Group({
      id: "hidden-sel",
      type: "FILE_URL",
      name: "FILE_URL",
      width: 50,
      height: 50,
    });
    ornate.layers.main.add(node);

    const { container } = renderWithoutProviders(
      <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, [node])}>
        <ContextMenu instance={ornate} visible={false} />
      </RecoilRoot>
    );

    expect(container.querySelector(".ornate-context-menu")).toBeNull();
  });

  describe("staying attached to the selection", () => {
    let fileGroup: Konva.Group;

    const renderSelected = () => {
      fileGroup = new Konva.Group({
        id: "ctx-follow-1",
        type: "FILE_URL",
        name: "FILE_URL",
        x: 100,
        y: 120,
        width: 120,
        height: 80,
      });
      ornate.layers.main.add(fileGroup);
      ornate.transformer.setSelectedNodes([fileGroup as never]);
      return renderWithoutProviders(
        <RecoilRoot initializeState={({ set }) => set(selectedShapesAtom, [fileGroup])}>
          <ContextMenu instance={ornate} />
        </RecoilRoot>
      );
    };

    const menuTransform = (container: HTMLElement) =>
      (container.querySelector(".ornate-context-menu") as HTMLElement).style.transform;

    const redraw = async () => {
      await act(async () => {
        ornate.layers.main.draw();
        await Promise.resolve();
      });
    };

    beforeEach(() => {
      vi.useFakeTimers();
    });

    afterEach(() => {
      vi.useRealTimers();
    });

    it("sits above the selection and flips below when there is no room above", async () => {
      const rectSpy = vi.spyOn(ornate.transformer, "_getNodeRect");
      rectSpy.mockReturnValue({ x: 100, y: 200, width: 120, height: 80, rotation: 0 });
      const { container } = renderSelected();
      await redraw();
      // Above: the menu's bottom edge stays above the selection's top edge (no overlap).
      expect(menuTransform(container)).toBe("translate(100px, 160px)");

      rectSpy.mockReturnValue({ x: 100, y: 10, width: 120, height: 80, rotation: 0 });
      ornate.stage.x(ornate.stage.x() + 1);
      await redraw();
      expect(menuTransform(container)).toBe("translate(100px, 94px)");
    });

    it("follows a stage pan of any kind", async () => {
      const { container } = renderSelected();
      await redraw();
      const before = menuTransform(container);

      ornate.stage.x(ornate.stage.x() + 150);
      await redraw();

      expect(menuTransform(container)).not.toBe(before);
    });

    it("follows a zoom", async () => {
      const { container } = renderSelected();
      await redraw();
      const before = menuTransform(container);

      ornate.stage.scale({ x: 2, y: 2 });
      await redraw();

      expect(menuTransform(container)).not.toBe(before);
    });

    it("follows a programmatic move of the selected shape", async () => {
      const { container } = renderSelected();
      await redraw();
      const before = menuTransform(container);

      fileGroup.x(fileGroup.x() + 200);
      await redraw();

      expect(menuTransform(container)).not.toBe(before);
    });

    it("is not held inside the canvas edge", async () => {
      const { container } = renderSelected();

      ornate.stage.position({ x: -500, y: -500 });
      await redraw();

      expect(menuTransform(container)).toMatch(/translate\(-\d+(\.\d+)?px, -\d+(\.\d+)?px\)/);
    });
  });
});
