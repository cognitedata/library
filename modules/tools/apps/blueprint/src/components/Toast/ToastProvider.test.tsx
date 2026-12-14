import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { useState } from "react";
import { defaultToastDuration } from "./Toast";
import { ToastProvider, useObscureToasts, useToast } from "./ToastProvider";

let api: ReturnType<typeof useToast>;
let setOverlay: (shown: boolean) => void;

const Overlay = () => {
  useObscureToasts();
  return null;
};

const Capture = () => {
  api = useToast();
  const [overlay, setOverlayState] = useState(false);
  setOverlay = setOverlayState;
  return overlay ? <Overlay /> : null;
};

describe("ToastProvider", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    render(
      <ToastProvider>
        <Capture />
      </ToastProvider>
    );
  });

  it("returns the stored id for back-to-back shows of the same key, so hiding it works", () => {
    let first = "";
    let second = "";
    act(() => {
      first = api.showToast({ title: "Deleting…", duration: 0, dedupeKey: "progress" });
      second = api.showToast({ title: "Deleting…", duration: 0, dedupeKey: "progress" });
    });
    expect(second).toBe(first);
    expect(screen.getAllByText("Deleting…")).toHaveLength(1);
    act(() => api.hideToast(second));
    expect(screen.queryByText("Deleting…")).toBeNull();
  });

  it("drops toasts behind a blocking overlay and pauses them until it lifts", () => {
    act(() => {
      api.showToast({ title: "Deleted", variant: "delete" });
    });
    act(() => setOverlay(true));
    expect(screen.getByText("Deleted").closest("[data-obscured]")).toBeTruthy();
    act(() => vi.advanceTimersByTime(20_000));
    expect(screen.queryByText("Deleted")).toBeTruthy();

    act(() => setOverlay(false));
    expect(screen.getByText("Deleted").closest("[data-obscured]")).toBeNull();
    act(() => vi.advanceTimersByTime(6_100));
    expect(screen.queryByText("Deleted")).toBeNull();
  });
  afterEach(() => vi.useRealTimers());

  it("shows a repeated toast once, counts it and restarts its timer", () => {
    act(() => {
      api.showToast({ title: "Save not completed", message: "Loading", variant: "warning" });
    });
    act(() => vi.advanceTimersByTime(5000));
    act(() => {
      api.showToast({ title: "Save not completed", message: "Loading", variant: "warning" });
    });

    expect(screen.getAllByText("Save not completed")).toHaveLength(1);
    expect(screen.getByLabelText("Shown 2 times")).toBeTruthy();
    // 5 s after the repeat, the restarted 6 s timer has not run out yet.
    act(() => vi.advanceTimersByTime(5000));
    expect(screen.queryByText("Save not completed")).toBeTruthy();
    act(() => vi.advanceTimersByTime(1100));
    expect(screen.queryByText("Save not completed")).toBeNull();
  });

  it("uses one toast per dedupe key even when the text changes", () => {
    act(() => {
      api.showToast({ title: "Not saved", message: "Try 1", dedupeKey: "save" });
      api.showToast({ title: "Not saved", message: "Try 2", dedupeKey: "save" });
    });
    expect(screen.getAllByText("Not saved")).toHaveLength(1);
    expect(screen.getByText("Try 2")).toBeTruthy();
  });

  it("pauses while hovered", () => {
    act(() => {
      api.showToast({ title: "Hello", message: "World" });
    });
    fireEvent.mouseEnter(screen.getByRole("status"));
    act(() => vi.advanceTimersByTime(20_000));
    expect(screen.queryByText("Hello")).toBeTruthy();
    fireEvent.mouseLeave(screen.getByRole("status"));
    act(() => vi.advanceTimersByTime(6_100));
    expect(screen.queryByText("Hello")).toBeNull();
  });

  it("keeps a caller's own duration and shows a countdown bar", () => {
    act(() => {
      api.showToast({ title: "Deleted 2 items", variant: "delete", duration: 10_000 });
    });
    expect(screen.getByTestId("toast-countdown")).toBeTruthy();
    act(() => vi.advanceTimersByTime(9_000));
    expect(screen.queryByText("Deleted 2 items")).toBeTruthy();
  });

  it("gives errors a little longer", () => {
    expect(defaultToastDuration("error")).toBe(8000);
    expect(defaultToastDuration("success")).toBe(6000);
  });
});
