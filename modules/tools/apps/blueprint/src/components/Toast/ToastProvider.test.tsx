import { act, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ToastProvider, useToast } from "./ToastProvider";

let api: ReturnType<typeof useToast>;

const Capture = () => {
  api = useToast();
  return null;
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

  afterEach(() => vi.useRealTimers());

  it("deduplicates repeated toasts with ×N count and restarts timer", () => {
    act(() => {
      api.showToast({ title: "Save not completed", message: "Loading", variant: "warning" });
    });
    act(() => vi.advanceTimersByTime(5000));
    act(() => {
      api.showToast({ title: "Save not completed", message: "Loading", variant: "warning" });
    });

    expect(screen.getAllByText("Save not completed")).toHaveLength(1);
    expect(screen.getByLabelText("Shown 2 times")).toBeTruthy();
    act(() => vi.advanceTimersByTime(6100));
    expect(screen.queryByText("Save not completed")).toBeNull();
  });

  it("uses one toast per dedupeKey and returns the same id", () => {
    let first = "";
    let second = "";
    act(() => {
      first = api.showToast({ title: "Not saved", message: "Try 1", dedupeKey: "save" });
      second = api.showToast({ title: "Not saved", message: "Try 2", dedupeKey: "save" });
    });
    expect(second).toBe(first);
    expect(screen.getAllByText("Not saved")).toHaveLength(1);
    expect(screen.getByText("Try 2")).toBeTruthy();
  });
});
