/**
 * REGRESSION: panning or zooming paints the shapes and annotation boxes that come into view.
 *
 * History: the repaint after a pan waited 550 ms after the LAST wheel/drag event and was restarted
 * by every tick, the hand tool's drag (`dragmove`) was not listened to at all, and a pan pass
 * could be forced to repaint (and reset) everything. Boxes that were off screen when rules were
 * evaluated stayed purple until the view had been still for a while. (The boxes themselves are
 * created for the whole sheet at load; only their paint was missing.)
 *
 * LOCK: a pass carrying the same results paints only what is not painted yet; a shape counts as
 * painted only after its pass painted it; `Blueprint.test.tsx` ("paints shapes that pan into view
 * while dragging and wheeling") covers the events and the timing.
 */
import {
  applyRuleOutputToShape,
  getViewportBounds,
  isShapeInViewport,
  planCanvasPass,
} from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import type { RuleOutput } from "@/Blueprint/typings";
import Konva from "konva";
import { describe, expect, it } from "vitest";

const FIRING = [{ id: "rg-1", fill: "#00aa00" } as RuleOutput];

describe("pan and zoom passes", () => {
  it("paint what came into view, once, and leave painted shapes alone", () => {
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 800,
      height: 600,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const nodes = new Map<string, Konva.Rect>(
      [
        ["a", 0],
        ["b", 5000],
        ["c", 9000],
      ].map(([key, x]) => {
        const rect = new Konva.Rect({
          id: String(key),
          type: "RECT",
          name: "drawing",
          x: Number(x),
          y: 10,
          width: 60,
          height: 30,
          fill: "transparent",
          _originalAttrs: { fill: "transparent" },
        });
        layer.add(rect);
        return [String(key), rect];
      })
    );
    const outputs = Object.fromEntries([...nodes.keys()].map((key) => [key, FIRING]));
    const sigCache = new Map<string, string>();
    const painted = new Map<string, Konva.Node>();

    // What `applyCanvasUpdatesBatched` does for a pan/zoom pass.
    const viewportPass = () => {
      const { changedOutputs, pendingSigUpdates } = planCanvasPass({
        outputs,
        sigCache,
        paintedNodeGone: (key) => !painted.get(key)?.getStage(),
        runPassSource: "viewport-dragmove",
        msSinceToggle: 1_000,
        toggleWindowMs: 10_000,
      });
      const sigs = new Map(pendingSigUpdates);
      const bounds = getViewportBounds(stage);
      const touched: string[] = [];
      for (const key of Object.keys(changedOutputs)) {
        const node = nodes.get(key);
        if (!node || !isShapeInViewport(node, stage, bounds)) continue;
        applyRuleOutputToShape(node, key, changedOutputs[key], {});
        sigCache.set(key, sigs.get(key) as string);
        painted.set(key, node);
        touched.push(key);
      }
      return touched;
    };

    expect(viewportPass()).toEqual(["a"]);
    expect(nodes.get("b")?.attrs.fill).toBe("transparent");

    stage.x(-5000);
    expect(viewportPass()).toEqual(["b"]);
    expect(nodes.get("b")?.attrs.fill).not.toBe("transparent");
    // Nothing is painted twice.
    expect(viewportPass()).toEqual([]);

    stage.x(-9000);
    expect(viewportPass()).toEqual(["c"]);
    expect(nodes.get("c")?.attrs.fill).not.toBe("transparent");
  });
});
