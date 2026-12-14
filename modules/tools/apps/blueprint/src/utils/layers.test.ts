import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { describe, expect, it } from "vitest";

import { LAYERS, LAYER_CLASS } from "./layers";

describe("layer scale", () => {
  it("stacks canvas chrome < cards < drawers < modals < confirms < popups < tooltips < toasts < overlays < blocking dialogs", () => {
    const order = [
      LAYERS.canvasChrome,
      LAYERS.canvasTextEditor,
      LAYERS.card,
      LAYERS.drawer,
      LAYERS.modal,
      LAYERS.confirm,
      LAYERS.popup,
      LAYERS.tooltip,
      LAYERS.toast,
      LAYERS.overlay,
      LAYERS.blockingDialog,
    ];
    expect([...order].sort((a, b) => a - b)).toEqual(order);
    // Must-answer dialogs the page overlay may wait on must never sit under it.
    expect(LAYERS.blockingDialog).toBeGreaterThan(LAYERS.overlay);
    expect(LAYERS.canvasTextEditor).toBeLessThan(1000);
  });

  it("the Tailwind classes match the numbers", () => {
    for (const [layer, value] of Object.entries(LAYERS)) {
      expect(LAYER_CLASS[layer as keyof typeof LAYERS]).toBe(`z-[${value}]`);
    }
  });

  it("style.css puts Cogs modals, confirm dialogs, blocking dialogs and drawers on the same numbers", () => {
    const css = readFileSync(resolve(__dirname, "../style.css"), "utf8");
    const zFor = (selectorStart: string) => {
      const start = css.indexOf(selectorStart);
      expect(start).toBeGreaterThanOrEqual(0);
      const block = css.slice(css.indexOf("{", start), css.indexOf("}", start));
      return Number(/z-index:\s*(\d+)/.exec(block)?.[1]);
    };
    expect(zFor("body .cogs-v11.cogs-modal-backdrop,")).toBe(LAYERS.modal);
    expect(zFor("body .cogs-v11.cogs-modal-root:has(.blueprint-confirm-dialog)")).toBe(
      LAYERS.confirm
    );
    expect(zFor("body .cogs-v11.cogs-modal-root:has(.blueprint-blocking-dialog)")).toBe(
      LAYERS.blockingDialog
    );
    expect(zFor("body .cogs-v11.cogs-drawer")).toBe(LAYERS.drawer);
    expect(css).not.toContain("blueprint-modal-elevated");
  });
});
