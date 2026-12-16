import { act, render, screen } from "@testing-library/react";
import type Konva from "konva";
import type { RefObject } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ToastProvider } from "@/components/Toast/ToastProvider";
import type { CogniteOrnate } from "@/ornate";
import { reportLockedAttempt } from "@/ornate/lock/frozen";
import { createKonvaStage } from "@/test-utils/konva-mock";

import { LOCKED_HINT_MESSAGE, LOCKED_HINT_TITLE, useLockedDragHint } from "./useLockedDragHint";

function Probe({
  viewer,
  isReady,
}: {
  viewer: RefObject<CogniteOrnate | undefined>;
  isReady: boolean;
}) {
  useLockedDragHint(viewer, isReady);
  return null;
}

describe("useLockedDragHint", () => {
  let stage: Konva.Stage;
  let viewer: RefObject<CogniteOrnate | undefined>;

  beforeEach(() => {
    vi.useFakeTimers();
    ({ stage } = createKonvaStage());
    viewer = { current: { stage } as CogniteOrnate };
  });

  afterEach(() => {
    vi.useRealTimers();
    stage.destroy();
  });

  const attempt = () => act(() => reportLockedAttempt({ stage }));
  const renderHint = (isReady = true) =>
    render(
      <ToastProvider>
        <Probe viewer={viewer} isReady={isReady} />
      </ToastProvider>
    );

  it("calls a locked page a sheet, and says what the lock blocks", () => {
    expect(LOCKED_HINT_MESSAGE).toBe(
      "This sheet is locked. Unlock it to move, edit or draw on it."
    );
  });

  it("explains every blocked attempt with one toast that counts the repeats", () => {
    renderHint();
    attempt();
    attempt();
    attempt();
    expect(screen.getAllByText(LOCKED_HINT_TITLE)).toHaveLength(1);
    expect(screen.getByText(LOCKED_HINT_MESSAGE)).toBeTruthy();
    expect(screen.getByLabelText("Shown 3 times")).toBeTruthy();
  });

  it("explains again after the toast went away, not just once per session", () => {
    renderHint();
    attempt();
    act(() => vi.advanceTimersByTime(6_000));
    expect(screen.queryByText(LOCKED_HINT_MESSAGE)).toBeNull();
    attempt();
    expect(screen.getByText(LOCKED_HINT_MESSAGE)).toBeTruthy();
  });

  it("waits for the canvas and stops listening once unmounted", () => {
    const { rerender, unmount } = renderHint(false);
    attempt();
    expect(screen.queryByText(LOCKED_HINT_MESSAGE)).toBeNull();
    rerender(
      <ToastProvider>
        <Probe viewer={viewer} isReady />
      </ToastProvider>
    );
    attempt();
    expect(screen.getByText(LOCKED_HINT_MESSAGE)).toBeTruthy();
    unmount();
    expect(() => attempt()).not.toThrow();
  });

  it("does nothing without a toast provider", () => {
    render(<Probe viewer={viewer} isReady />);
    expect(() => attempt()).not.toThrow();
  });
});
