import { describe, expect, it } from "vitest";

import debouncedInputType, {
  getInputTypeFromWheelEvent,
  WheelEventInputType,
} from "./input-device";

describe("getInputTypeFromWheelEvent", () => {
  it("detects touchpad pan when wheelDeltaY is undefined", () => {
    const event = { deltaY: 10 } as WheelEvent;
    expect(getInputTypeFromWheelEvent(event)).toBe(WheelEventInputType.TOUCHPAD_PAN);
  });

  it("detects mouse wheel for large vertical chrome-style deltas", () => {
    const event = {
      wheelDeltaY: -120,
      deltaY: 120,
    } as WheelEvent & { wheelDeltaY: number };
    expect(getInputTypeFromWheelEvent(event)).toBe(WheelEventInputType.MOUSE_WHEEL);
  });

  it("detects touchpad pinch-to-zoom for small vertical deltas", () => {
    const event = {
      wheelDeltaY: -120,
      deltaY: 12,
    } as WheelEvent & { wheelDeltaY: number };
    expect(getInputTypeFromWheelEvent(event)).toBe(WheelEventInputType.TOUCHPAD_PINCH_TO_ZOOM);
  });

  it("falls back to touchpad pan for non-chrome wheel multiples", () => {
    const event = {
      wheelDeltaY: -100,
      deltaY: 50,
    } as WheelEvent & { wheelDeltaY: number };
    expect(getInputTypeFromWheelEvent(event)).toBe(WheelEventInputType.TOUCHPAD_PAN);
  });
});

describe("debouncedInputType", () => {
  it("returns the same classification as the underlying detector", () => {
    const event = { wheelDeltaY: -120, deltaY: 120 } as WheelEvent & { wheelDeltaY: number };
    expect(debouncedInputType(event)).toBe(WheelEventInputType.MOUSE_WHEEL);
  });
});
