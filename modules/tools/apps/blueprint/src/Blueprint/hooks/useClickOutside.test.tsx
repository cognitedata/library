import { fireEvent, renderHook } from "@testing-library/react";
import { createRef } from "react";
import { describe, expect, it, vi } from "vitest";
import useOnClickOutside from "./useClickOutside";

describe("useOnClickOutside", () => {
  it("invokes handler for outside mousedown", () => {
    const handler = vi.fn();
    const ref = createRef<HTMLDivElement>();
    renderHook(() => useOnClickOutside(ref, handler));

    const inside = document.createElement("div");
    const outside = document.createElement("div");
    document.body.appendChild(inside);
    document.body.appendChild(outside);
    Object.defineProperty(ref, "current", { value: inside, writable: true });

    fireEvent.mouseDown(outside);
    expect(handler).toHaveBeenCalledTimes(1);

    fireEvent.mouseDown(inside);
    expect(handler).toHaveBeenCalledTimes(1);

    document.body.removeChild(inside);
    document.body.removeChild(outside);
  });

  it("invokes handler for outside touchstart", () => {
    const handler = vi.fn();
    const ref = createRef<HTMLDivElement>();
    renderHook(() => useOnClickOutside(ref, handler));

    const inside = document.createElement("div");
    const outside = document.createElement("div");
    document.body.appendChild(inside);
    document.body.appendChild(outside);
    Object.defineProperty(ref, "current", { value: inside, writable: true });

    fireEvent.touchStart(outside);
    expect(handler).toHaveBeenCalledTimes(1);

    document.body.removeChild(inside);
    document.body.removeChild(outside);
  });
});
