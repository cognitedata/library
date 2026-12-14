import type Konva from "konva";
import { describe, expect, it, vi } from "vitest";

import {
  ASSET_CARD_SIZE,
  SHAPE_CLEARANCE,
  TIMESERIES_CARD_SIZE,
  clampCardPositionToViewport,
  computeCardPosition,
  inflateStageRect,
  placeCard,
  rectsOverlap,
} from "@/Blueprint/AssetCard/positionCard";

/**
 * Regression: "If you select something with a popup, the popup shouldn't cover the thing you
 * selected. Like ever." The card was clamped into the viewport and nudged away from toolbars
 * afterwards without checking the selected shape again, so near viewport edges and in small
 * windows it landed on top of the shape.
 */
function stage(width: number, height: number): Konva.Stage {
  const container = document.createElement("div");
  return {
    width: () => width,
    height: () => height,
    container: () => container,
    find: vi.fn(() => []),
  } as unknown as Konva.Stage;
}

const VIEWPORTS = [
  { width: 1600, height: 900 },
  { width: 1024, height: 700 },
  { width: 800, height: 600 },
  { width: 500, height: 400 },
];
const SHAPE_SIZES = [
  { width: 120, height: 60 },
  { width: 300, height: 200 },
];
const CARDS = [ASSET_CARD_SIZE, TIMESERIES_CARD_SIZE];

function shapesIn(vp: { width: number; height: number }, size: { width: number; height: number }) {
  const xs = [0, 0.25, 0.5, 0.75, 1].map((f) => f * (vp.width - size.width));
  const ys = [0, 0.25, 0.5, 0.75, 1].map((f) => f * (vp.height - size.height));
  return xs.flatMap((x) => ys.map((y) => ({ x, y, ...size })));
}

describe("a popup never covers the shape it belongs to", () => {
  it("computeCardPosition keeps the card off the shape in every viewport and position", () => {
    let cases = 0;
    for (const vp of VIEWPORTS) {
      for (const size of SHAPE_SIZES) {
        for (const card of CARDS) {
          for (const shape of shapesIn(vp, size)) {
            const { x, y } = computeCardPosition(shape, stage(vp.width, vp.height), card);
            const rect = { x, y, width: card.width, height: card.height };
            expect(rectsOverlap(rect, shape), JSON.stringify({ vp, shape, card, x, y })).toBe(
              false
            );
            cases += 1;
          }
        }
      }
    }
    expect(cases).toBeGreaterThan(100);
  });

  it("keeps the card header reachable when the card has to leave the viewport", () => {
    const vp = { width: 500, height: 400 };
    const shape = { x: 100, y: 100, width: 300, height: 200 };
    const { position } = placeCard(shape, stage(vp.width, vp.height), TIMESERIES_CARD_SIZE);
    const card = { ...position, ...TIMESERIES_CARD_SIZE };
    expect(rectsOverlap(card, shape)).toBe(false);
    // Some of the card (including its top-left header corner area) is on screen.
    expect(position.x).toBeLessThan(vp.width);
    expect(position.y).toBeLessThan(vp.height);
    expect(position.x + card.width).toBeGreaterThan(0);
    expect(position.y + card.height).toBeGreaterThan(0);
  });

  it("follow clamping never pulls the card onto the shape", () => {
    for (const vp of VIEWPORTS) {
      for (const card of CARDS) {
        for (const shape of shapesIn(vp, SHAPE_SIZES[0])) {
          // The card sits to the right of the shape, as placed; near the right edge the viewport
          // clamp alone would slide it back over the shape.
          const raw = { x: shape.x + shape.width + 12, y: shape.y };
          const { x, y } = clampCardPositionToViewport(
            raw,
            card,
            stage(vp.width, vp.height),
            shape
          );
          const rect = { x, y, width: card.width, height: card.height };
          expect(rectsOverlap(rect, shape), JSON.stringify({ vp, shape, card, x, y })).toBe(false);
        }
      }
    }
  });

  it("keeps a card the user dragged onto the shape where they put it", () => {
    const vp = { width: 1200, height: 800 };
    const shape = { x: 400, y: 200, width: 200, height: 100 };
    const dragged = { x: 420, y: 210 };
    const result = clampCardPositionToViewport(
      dragged,
      ASSET_CARD_SIZE,
      stage(vp.width, vp.height),
      shape
    );
    expect(result).toEqual(dragged);
  });

  it("exposes the clearance used around the shape", () => {
    const shape = { x: 10, y: 10, width: 10, height: 10 };
    expect(inflateStageRect(shape, SHAPE_CLEARANCE).width).toBe(10 + 2 * SHAPE_CLEARANCE);
  });
});
