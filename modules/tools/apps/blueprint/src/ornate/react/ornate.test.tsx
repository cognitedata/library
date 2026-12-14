import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { Rect } from "../shapes";
import { Ornate } from "./ornate";

describe("Ornate react component", () => {
  beforeEach(() => {
    mountOrnateContainer("ornate-react-host");
  });

  afterEach(() => {
    document.body.innerHTML = "";
  });

  it("mounts CogniteOrnate and calls onReady", async () => {
    const onReady = vi.fn();
    renderWithProviders(<Ornate id="ornate-react-host" onReady={onReady} />);
    await waitFor(() => expect(onReady).toHaveBeenCalled());
    expect(onReady.mock.calls[0][0].stage).toBeDefined();
  });

  it("adds shapes from prop and calls onShapesReady once", async () => {
    const onShapesReady = vi.fn();
    const shapes = [new Rect({ id: "react-rect-1", x: 0, y: 0, width: 40, height: 30 })];

    renderWithProviders(
      <Ornate id="ornate-react-host" shapes={shapes} onShapesReady={onShapesReady} />
    );

    await waitFor(() => expect(onShapesReady).toHaveBeenCalledTimes(1));
    const instance = onShapesReady.mock.calls[0][0];
    expect(instance.getNodeById("react-rect-1", { silent: true })).toBeDefined();
  });

  it("renders child content inside provider", async () => {
    renderWithProviders(
      <Ornate id="ornate-react-host">
        <div data-testid="ornate-child">child panel</div>
      </Ornate>
    );
    await waitFor(() => expect(screen.getByTestId("ornate-child")).toBeInTheDocument());
  });

  it("removes shapes when shapes prop shrinks", async () => {
    const onShapesReady = vi.fn();
    const rect = new Rect({ id: "react-rect-remove", x: 0, y: 0, width: 20, height: 20 });
    const { rerender } = renderWithProviders(
      <Ornate id="ornate-react-host" shapes={[rect]} onShapesReady={onShapesReady} />
    );

    await waitFor(() => expect(onShapesReady).toHaveBeenCalled());
    const instance = onShapesReady.mock.calls[0][0];
    expect(instance.getNodeById("react-rect-remove", { silent: true })).toBeDefined();

    rerender(<Ornate id="ornate-react-host" shapes={[]} onShapesReady={onShapesReady} />);
    await waitFor(() =>
      expect(instance.getNodeById("react-rect-remove", { silent: true })).toBeUndefined()
    );
  });

  it("switches active tool on the ornate instance", async () => {
    const onReady = vi.fn();
    const { rerender } = renderWithProviders(
      <Ornate id="ornate-react-host" activeTool="HAND" onReady={onReady} />
    );
    await waitFor(() => expect(onReady).toHaveBeenCalled());
    const instance = onReady.mock.calls[0][0];
    const setActiveTool = vi.spyOn(instance, "setActiveTool");

    rerender(<Ornate id="ornate-react-host" activeTool="RECT" onReady={onReady} />);
    await waitFor(() => expect(setActiveTool).toHaveBeenCalledWith("RECT"));
  });

  it("destroys ornate instance on unmount", async () => {
    const onReady = vi.fn();
    const { unmount } = renderWithProviders(<Ornate id="ornate-react-host" onReady={onReady} />);
    await waitFor(() => expect(onReady).toHaveBeenCalled());
    const instance = onReady.mock.calls[0][0];
    const destroy = vi.spyOn(instance, "destroy");

    unmount();
    expect(destroy).toHaveBeenCalled();
  });
});
