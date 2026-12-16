import { beforeEach, describe, expect, it } from "vitest";

import { resetPdfRenderSlotForTesting, withPdfRenderSlot } from "./pdf-render-slot";

describe("withPdfRenderSlot", () => {
  beforeEach(() => {
    resetPdfRenderSlotForTesting();
  });

  it("runs the provided function and returns its result", async () => {
    const result = await withPdfRenderSlot(async () => 42);
    expect(result).toBe(42);
  });

  it("serializes concurrent pdf renders", async () => {
    const order: string[] = [];
    const first = withPdfRenderSlot(async () => {
      order.push("first-start");
      await new Promise((r) => setTimeout(r, 30));
      order.push("first-end");
      return "first";
    });
    const second = withPdfRenderSlot(async () => {
      order.push("second-start");
      return "second";
    });

    expect(await first).toBe("first");
    expect(await second).toBe("second");
    expect(order).toEqual(["first-start", "first-end", "second-start"]);
  });

  it("serves mount waiters before background waiters with concurrency 1", async () => {
    const executed: string[] = [];
    let currentActive = 0;
    let maxObservedActive = 0;

    const trackActive = async <T>(fn: () => Promise<T>): Promise<T> => {
      currentActive++;
      if (currentActive > maxObservedActive) {
        maxObservedActive = currentActive;
      }
      try {
        return await fn();
      } finally {
        currentActive--;
      }
    };

    // Task 1: active background render
    const t1 = withPdfRenderSlot(
      () =>
        trackActive(async () => {
          executed.push("t1-start");
          await new Promise((r) => setTimeout(r, 40));
          executed.push("t1-end");
          return "t1";
        }),
      "background"
    );

    // Give t1 time to acquire the slot
    await new Promise((r) => setTimeout(r, 5));

    // While t1 is running, queue tasks in mixed priority order
    const t2Bg = withPdfRenderSlot(
      () =>
        trackActive(async () => {
          executed.push("t2-bg");
          return "t2";
        }),
      "background"
    );

    const t3Mount = withPdfRenderSlot(
      () =>
        trackActive(async () => {
          executed.push("t3-mount");
          return "t3";
        }),
      "mount"
    );

    const t4Bg = withPdfRenderSlot(
      () =>
        trackActive(async () => {
          executed.push("t4-bg");
          return "t4";
        }),
      "background"
    );

    const t5Mount = withPdfRenderSlot(
      () =>
        trackActive(async () => {
          executed.push("t5-mount");
          return "t5";
        }),
      "mount"
    );

    await Promise.all([t1, t2Bg, t3Mount, t4Bg, t5Mount]);

    // Concurrency must never exceed 1
    expect(maxObservedActive).toBe(1);

    // Mount waiters (t3, t5) must run before background waiters (t2, t4)
    expect(executed).toEqual(["t1-start", "t1-end", "t3-mount", "t5-mount", "t2-bg", "t4-bg"]);
  });
});
