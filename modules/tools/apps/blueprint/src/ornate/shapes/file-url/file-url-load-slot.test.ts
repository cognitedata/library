import { describe, expect, it } from "vitest";

import { withFileUrlLoadSlot } from "./file-url-load-slot";

describe("withFileUrlLoadSlot", () => {
  it("runs the provided function and returns its result", async () => {
    const result = await withFileUrlLoadSlot(async () => "loaded");
    expect(result).toBe("loaded");
  });

  it("runs at most two file-url loads at once", async () => {
    const order: string[] = [];
    const slow = (name: string) =>
      withFileUrlLoadSlot(async () => {
        order.push(`${name}-start`);
        await new Promise((r) => setTimeout(r, 30));
        order.push(`${name}-end`);
        return name;
      });
    const runs = [slow("a"), slow("b"), slow("c")];

    expect(await Promise.all(runs)).toEqual(["a", "b", "c"]);
    expect(order.slice(0, 2)).toEqual(["a-start", "b-start"]);
    expect(order.indexOf("c-start")).toBeGreaterThan(order.indexOf("a-end"));
  });
});
