/**
 * REGRESSION: turning a rule on paints the boxes, and they stay painted (no flash back to purple).
 *
 * History: right after a toggle, every paint pass was forced to clear shapes to their base look for
 * 10 s, also pan/zoom passes that only carry cached results, and partial passes cleared shapes they
 * had not evaluated. Pan/zoom passes also read results that state did not hold yet (large
 * blueprints commit them 3 s later), so they put the pre-toggle "no rule fires" back. A box painted
 * while the pointer was on it fell back to its saved fill when the pointer left. The component
 * level (`Blueprint.test.tsx`: "pan repaint keeps the colours ...") covers the stale results.
 *
 * LOCK: a reset needs a verdict (the shape was evaluated in that pass, or is cleared on purpose);
 * pan/zoom passes never force or clear; leaving a painted box keeps its paint.
 */
import {
  applyRuleOutputToShape,
  isViewportPaintPass,
  planCanvasPass,
} from "@/Blueprint/Blueprint/blueprint-canvas.lib";
import type { RuleOutput } from "@/Blueprint/typings";
import {
  ANNOTATION_HOVER_FILL,
  configureDefaultDiagramAnnotationMarker,
  isDefaultDiagramAnnotationMarker,
} from "@/Blueprint/utils/annotation-canvas";
import Konva from "konva";
import { describe, expect, it } from "vitest";

const FIRING: RuleOutput[] = [{ id: "rg-1", fill: "#ef4444" } as RuleOutput];
const TOGGLE_WINDOW_MS = 10_000;

function plan(overrides: Partial<Parameters<typeof planCanvasPass>[0]>) {
  return planCanvasPass({
    outputs: {},
    sigCache: new Map(),
    paintedNodeGone: () => false,
    msSinceToggle: 1_000,
    toggleWindowMs: TOGGLE_WINDOW_MS,
    ...overrides,
  });
}

describe("which shapes a paint pass may reset", () => {
  it("never forces or clears for a pan/zoom pass, also right after a toggle", () => {
    const sigCache = new Map([["a", JSON.stringify(FIRING)]]);
    const result = plan({
      outputs: { a: FIRING },
      sigCache,
      runPassSource: "viewport-wheel",
    });
    expect(isViewportPaintPass("viewport-wheel")).toBe(true);
    expect(result.forceRepaintAfterToggle).toBe(false);
    expect(result.changedOutputs).toEqual({});
    expect(result.clearKeys.size).toBe(0);
  });

  it("clears only the shapes a toggle pass evaluated", () => {
    const result = plan({
      outputs: { evaluated: [], cached: [] },
      runPassSource: "ruleState-immediate",
      forceRepaint: true,
      evaluatedKeys: new Set(["evaluated"]),
      fullPass: false,
    });
    expect([...result.clearKeys]).toEqual(["evaluated"]);
    // Both are repainted (cheap and harmless); only the evaluated one may be reset to base.
    expect(Object.keys(result.changedOutputs).sort()).toEqual(["cached", "evaluated"]);
  });

  it("keeps clearing shapes a full pass no longer evaluates (unlinked rule groups)", () => {
    const sigCache = new Map([["gone", JSON.stringify(FIRING)]]);
    const result = plan({
      outputs: { a: FIRING },
      sigCache,
      evaluatedKeys: new Set(["a"]),
      fullPass: true,
    });
    expect(result.changedOutputs.gone).toEqual([]);
    expect(result.clearKeys.has("gone")).toBe(true);
  });

  it("still empties everything on a toggle-off pass that carries no results", () => {
    const sigCache = new Map([["a", JSON.stringify(FIRING)]]);
    const result = plan({ outputs: {}, sigCache, forceRepaint: true });
    expect(result.changedOutputs.a).toEqual([]);
    expect(result.clearKeys.has("a")).toBe(true);
  });
});

describe("rule paint on a diagram annotation box", () => {
  const box = () => {
    const rect = new Konva.Rect({
      id: "box",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      coreAssetExternalId: "E-401A",
      parentFileId: "file-1",
      width: 40,
      height: 20,
      fill: "transparent",
    });
    configureDefaultDiagramAnnotationMarker(rect, undefined);
    return rect;
  };
  const paint = (rect: Konva.Rect, outputs: RuleOutput[], forceClear = false) =>
    applyRuleOutputToShape(rect, "box", outputs, {}, { forceClear });

  it("is not reset to the default look when the pointer leaves it", () => {
    const rect = box();
    rect.fire("mouseenter");
    expect(rect.attrs.fill).toBe(ANNOTATION_HOVER_FILL);

    paint(rect, FIRING);
    const painted = rect.attrs.fill;
    expect(painted).not.toBe("transparent");
    rect.fire("mouseleave");
    expect(rect.attrs.fill).toBe(painted);
  });

  it("still gives the default fill back after a plain hover", () => {
    const rect = box();
    rect.fire("mouseenter");
    rect.fire("mouseleave");
    expect(rect.attrs.fill).toBe("transparent");
  });

  it("leaves a rule colour that matches the legacy yellow alone on a restyle", () => {
    const rect = box();
    paint(rect, [{ id: "rg-1", fill: "rgb(247, 196, 49)" } as RuleOutput]);
    const painted = rect.attrs.fill;
    expect(isDefaultDiagramAnnotationMarker(rect)).toBe(false);
    configureDefaultDiagramAnnotationMarker(rect, undefined);
    expect(rect.attrs.fill).toBe(painted);
  });

  it("goes back to its base look when its rule is evaluated as not firing", () => {
    const rect = box();
    paint(rect, FIRING);
    paint(rect, [], true);
    expect(rect.attrs.fill).toBe("transparent");
  });
});
