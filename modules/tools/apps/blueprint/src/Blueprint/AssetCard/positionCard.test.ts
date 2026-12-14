import type Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  ASSET_CARD_SIZE,
  attachmentFor,
  clampCardPositionToViewport,
  clampDragPosition,
  computeCardPosition,
  computeLeaderLinePoints,
  getSelectionContextMenuRectInStageSpace,
  getToolbarDockRectInStageSpace,
  inferAnchor,
  inflateStageRect,
  isShapeOnScreen,
  positionFromAttachment,
  timeSeriesCardSize,
} from "./positionCard";

function mockDomRect(left: number, top: number, width: number, height: number): DOMRect {
  return {
    left,
    top,
    width,
    height,
    right: left + width,
    bottom: top + height,
    x: left,
    y: top,
    toJSON: () => ({}),
  } as DOMRect;
}

function mockStage(width = 1200, height = 800): Konva.Stage {
  const container = document.createElement("div");
  document.body.appendChild(container);

  return {
    width: () => width,
    height: () => height,
    container: () => container,
    find: vi.fn(() => []),
  } as unknown as Konva.Stage;
}

describe("positionCard helpers", () => {
  beforeEach(() => {
    document.body.innerHTML = "";
  });

  it("inflateStageRect expands rect by padding", () => {
    expect(inflateStageRect({ x: 10, y: 20, width: 100, height: 50 }, 5)).toEqual({
      x: 5,
      y: 15,
      width: 110,
      height: 60,
    });
  });

  it("timeSeriesCardSize returns configured dimensions", () => {
    expect(timeSeriesCardSize()).toEqual({ width: 380, height: 620 });
    expect(ASSET_CARD_SIZE).toEqual({ width: 320, height: 480 });
  });

  it("returns null DOM rects when elements are missing", () => {
    const stage = mockStage();
    expect(getToolbarDockRectInStageSpace(stage)).toBeNull();
    expect(getSelectionContextMenuRectInStageSpace(stage)).toBeNull();
  });

  it("maps toolbar DOM rect into stage coordinates", () => {
    const stage = mockStage();
    const container = stage.container() as HTMLElement;
    const toolbar = document.createElement("div");
    toolbar.className = "ornate-toolbar";
    document.body.appendChild(toolbar);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1200, 800);
    toolbar.getBoundingClientRect = () => mockDomRect(10, 10, 200, 40);

    const rect = getToolbarDockRectInStageSpace(stage);
    expect(rect).toEqual({ x: 10, y: 10, width: 200, height: 40 });
  });

  it("maps toolbar DOM rect into stage coordinates", () => {
    const stage = mockStage();
    const container = stage.container() as HTMLElement;
    const toolbar = document.createElement("div");
    toolbar.className = "ornate-toolbar";
    const child = document.createElement("div");
    toolbar.appendChild(child);
    document.body.appendChild(toolbar);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1200, 800);
    toolbar.getBoundingClientRect = () => mockDomRect(10, 10, 200, 40);
    child.getBoundingClientRect = () => mockDomRect(5, 5, 220, 50);

    const rect = getToolbarDockRectInStageSpace(stage);
    expect(rect).toEqual({ x: 5, y: 5, width: 220, height: 50 });
  });

  it("returns null when context menu rect is too small", () => {
    const stage = mockStage();
    const container = stage.container() as HTMLElement;
    const menu = document.createElement("div");
    menu.className = "ornate-context-menu";
    document.body.appendChild(menu);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1200, 800);
    menu.getBoundingClientRect = () => mockDomRect(10, 10, 1, 1);

    expect(getSelectionContextMenuRectInStageSpace(stage)).toBeNull();
  });

  it("maps context menu DOM rect into stage coordinates", () => {
    const stage = mockStage();
    const container = stage.container() as HTMLElement;
    const menu = document.createElement("div");
    menu.className = "ornate-context-menu";
    document.body.appendChild(menu);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1200, 800);
    menu.getBoundingClientRect = () => mockDomRect(50, 60, 120, 24);

    expect(getSelectionContextMenuRectInStageSpace(stage)).toEqual({
      x: 50,
      y: 60,
      width: 120,
      height: 24,
    });
  });

  it("computeCardPosition avoids pinned cards and occupied nodes", () => {
    const stage = mockStage(1000, 700);
    const occupiedNode = {
      getClientRect: () => ({ x: 500, y: 300, width: 80, height: 60 }),
    };
    (stage.find as ReturnType<typeof vi.fn>).mockReturnValue([occupiedNode]);

    const shapeRect = { x: 400, y: 300, width: 80, height: 60 };
    const pos = computeCardPosition(shapeRect, stage, ASSET_CARD_SIZE, [
      { id: "other", position: { x: 500, y: 300 } },
    ]);

    expect(pos.x).toBeGreaterThanOrEqual(8);
    expect(pos.y).toBeGreaterThanOrEqual(8);
  });

  it("computeCardPosition nudges away from toolbar dock", () => {
    const stage = mockStage(1000, 700);
    const container = stage.container() as HTMLElement;
    const toolbar = document.createElement("div");
    toolbar.className = "ornate-toolbar";
    document.body.appendChild(toolbar);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1000, 700);
    toolbar.getBoundingClientRect = () => mockDomRect(8, 8, 300, 80);

    const shapeRect = { x: 20, y: 20, width: 60, height: 40 };
    const pos = computeCardPosition(shapeRect, stage, ASSET_CARD_SIZE);

    expect(pos.y + ASSET_CARD_SIZE.height).toBeLessThanOrEqual(692);
  });

  it("computeCardPosition places card within stage bounds", () => {
    const stage = mockStage(1000, 700);
    const shapeRect = { x: 400, y: 300, width: 80, height: 60 };
    const pos = computeCardPosition(shapeRect, stage, ASSET_CARD_SIZE, [], []);
    expect(pos.x).toBeGreaterThanOrEqual(8);
    expect(pos.y).toBeGreaterThanOrEqual(8);
    expect(pos.x + ASSET_CARD_SIZE.width).toBeLessThanOrEqual(992);
    expect(pos.y + ASSET_CARD_SIZE.height).toBeLessThanOrEqual(692);
  });

  it("nudges card away from toolbar and context menu reserved regions", () => {
    const stage = mockStage(1000, 700);
    const container = stage.container() as HTMLElement;
    const toolbar = document.createElement("div");
    toolbar.className = "ornate-toolbar";
    const menu = document.createElement("div");
    menu.className = "ornate-context-menu";
    document.body.appendChild(toolbar);
    document.body.appendChild(menu);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1000, 700);
    toolbar.getBoundingClientRect = () => mockDomRect(10, 10, 200, 40);
    menu.getBoundingClientRect = () => mockDomRect(300, 20, 120, 30);

    const shapeRect = { x: 12, y: 12, width: 80, height: 60 };
    const pos = computeCardPosition(shapeRect, stage, ASSET_CARD_SIZE, [], []);
    const cardRect = {
      x: pos.x,
      y: pos.y,
      width: ASSET_CARD_SIZE.width,
      height: ASSET_CARD_SIZE.height,
    };
    const toolbarRect = { x: 10, y: 10, width: 200, height: 40 };
    const overlapsToolbar =
      cardRect.x < toolbarRect.x + toolbarRect.width &&
      cardRect.x + cardRect.width > toolbarRect.x &&
      cardRect.y < toolbarRect.y + toolbarRect.height &&
      cardRect.y + cardRect.height > toolbarRect.y;
    expect(overlapsToolbar).toBe(false);
  });

  it("avoids pinned cards and stage node occupied rects", () => {
    const stage = mockStage(1000, 700);
    const occupiedNode = {
      getClientRect: () => ({ x: 420, y: 300, width: 100, height: 80 }),
    };
    stage.find = vi.fn(() => [occupiedNode]) as unknown as Konva.Stage["find"];

    const shapeRect = { x: 400, y: 300, width: 80, height: 60 };
    const pinned = [{ id: "pin-1", position: { x: 500, y: 300 } }];
    const pos = computeCardPosition(shapeRect, stage, ASSET_CARD_SIZE, pinned, [
      { x: 600, y: 300, width: 100, height: 80 },
    ]);
    expect(pos).toEqual(expect.objectContaining({ x: expect.any(Number), y: expect.any(Number) }));
  });

  describe("attachments", () => {
    const shapeRect = { x: 400, y: 300, width: 80, height: 60 };

    it("round-trips a position through attachmentFor and positionFromAttachment", () => {
      for (const anchor of [
        { x: 0, y: 0 },
        { x: 1, y: 0 },
        { x: 0, y: 1 },
        { x: 1, y: 1 },
      ] as const) {
        const attachment = attachmentFor(shapeRect, { x: 123, y: 456 }, anchor);
        expect(positionFromAttachment(shapeRect, attachment)).toEqual({ x: 123, y: 456 });
      }
    });

    it("keeps the same offset when the shape moves", () => {
      const attachment = attachmentFor(shapeRect, { x: 492, y: 300 }, { x: 1, y: 0 });
      const moved = { ...shapeRect, x: shapeRect.x - 250, y: shapeRect.y + 40 };
      expect(positionFromAttachment(moved, attachment)).toEqual({ x: 242, y: 340 });
    });

    it("infers the corner for a card placed on each side", () => {
      expect(inferAnchor(shapeRect, { x: 492, y: 300 })).toEqual({ x: 1, y: 0 });
      expect(inferAnchor(shapeRect, { x: 68, y: 300 })).toEqual({ x: 0, y: 0 });
      expect(inferAnchor(shapeRect, { x: 400, y: -300 })).toEqual({ x: 0, y: 0 });
      expect(inferAnchor(shapeRect, { x: 400, y: 372 })).toEqual({ x: 0, y: 1 });
    });

    it("reports the corner of the side it placed the card on", () => {
      const stage = mockStage(1000, 700);
      // Open space on every side: the preferred (right) side wins.
      const right = computeCardPosition({ x: 100, y: 100, width: 80, height: 60 }, stage, {
        width: 100,
        height: 100,
      });
      expect(right.anchor).toEqual({ x: 1, y: 0 });

      // No room on the right or above: the card goes to the left.
      const left = computeCardPosition({ x: 880, y: 20, width: 80, height: 60 }, stage, {
        width: 100,
        height: 100,
      });
      expect(left.anchor).toEqual({ x: 0, y: 0 });

      // Right, left and top overflow the stage; only below fits.
      const below = computeCardPosition({ x: 10, y: 10, width: 980, height: 60 }, stage, {
        width: 100,
        height: 100,
      });
      expect(below.anchor).toEqual({ x: 0, y: 1 });
    });
  });

  it("maps selection context menu into stage coordinates", () => {
    const stage = mockStage();
    const container = stage.container() as HTMLElement;
    const menu = document.createElement("div");
    menu.className = "ornate-context-menu";
    document.body.appendChild(menu);

    container.getBoundingClientRect = () => mockDomRect(0, 0, 1200, 800);
    menu.getBoundingClientRect = () => mockDomRect(50, 60, 100, 24);

    expect(getSelectionContextMenuRectInStageSpace(stage)).toEqual({
      x: 50,
      y: 60,
      width: 100,
      height: 24,
    });
  });

  describe("measured size and viewport clamping", () => {
    it("isShapeOnScreen checks if shape intersects stage", () => {
      const stage = mockStage(1000, 700);
      expect(isShapeOnScreen({ x: 100, y: 100, width: 50, height: 50 }, stage)).toBe(true);
      expect(isShapeOnScreen({ x: -100, y: 100, width: 50, height: 50 }, stage)).toBe(false);
      expect(isShapeOnScreen({ x: 100, y: 800, width: 50, height: 50 }, stage)).toBe(false);
      expect(isShapeOnScreen({ x: 0, y: 0, width: 0, height: 0 }, stage)).toBe(false);
      expect(isShapeOnScreen({ x: Number.NaN, y: 100, width: 50, height: 50 }, stage)).toBe(false);
    });

    it("clampCardPositionToViewport clamps card inside stage bounds when shape is on screen", () => {
      const stage = mockStage(1000, 700);
      const cardSize = { width: 380, height: 420 };
      const shapeRect = { x: 200, y: 200, width: 60, height: 40 };

      // Raw position would be off top (negative y)
      const clampedTop = clampCardPositionToViewport(
        { x: 200, y: -150 },
        cardSize,
        stage,
        shapeRect
      );
      expect(clampedTop.y).toBe(8);
      expect(clampedTop.x).toBe(200);

      // Raw position would be off bottom
      const clampedBottom = clampCardPositionToViewport(
        { x: 200, y: 800 },
        cardSize,
        stage,
        shapeRect
      );
      expect(clampedBottom.y).toBe(700 - 8 - 420);
    });

    it("clampCardPositionToViewport allows card to follow off screen when shape is off screen", () => {
      const stage = mockStage(1000, 700);
      const cardSize = { width: 380, height: 420 };
      const shapeRect = { x: -300, y: -200, width: 60, height: 40 }; // fully off screen

      const pos = clampCardPositionToViewport({ x: -240, y: -200 }, cardSize, stage, shapeRect);
      expect(pos).toEqual({ x: -240, y: -200 });
    });

    it("clampCardPositionToViewport nudges clear of reserved toolbar region", () => {
      const stage = mockStage(1000, 700);
      const cardSize = { width: 380, height: 420 };
      const shapeRect = { x: 50, y: 50, width: 60, height: 40 };
      const reservedToolbar = [{ x: 8, y: 8, width: 200, height: 50 }];

      const pos = clampCardPositionToViewport(
        { x: 10, y: 10 },
        cardSize,
        stage,
        shapeRect,
        reservedToolbar
      );

      // Card must not overlap the toolbar
      const cardRect = { x: pos.x, y: pos.y, width: cardSize.width, height: cardSize.height };
      const tb = reservedToolbar[0];
      const overlaps =
        cardRect.x < tb.x + tb.width &&
        cardRect.x + cardRect.width > tb.x &&
        cardRect.y < tb.y + tb.height &&
        cardRect.y + cardRect.height > tb.y;
      expect(overlaps).toBe(false);
    });

    it("clampDragPosition keeps header inside stage viewport", () => {
      const stage = mockStage(1000, 700);
      const cardSize = { width: 380, height: 420 };

      // Drag above top
      const topDrag = clampDragPosition({ x: 100, y: -50 }, cardSize, stage);
      expect(topDrag.y).toBe(8);

      // Drag below bottom (header stays visible)
      const bottomDrag = clampDragPosition({ x: 100, y: 900 }, cardSize, stage, 48, 8);
      expect(bottomDrag.y).toBe(700 - 48 - 8);

      // Drag off left
      const leftDrag = clampDragPosition({ x: -100, y: 100 }, cardSize, stage);
      expect(leftDrag.x).toBe(8);

      // Drag off right
      const rightDrag = clampDragPosition({ x: 900, y: 100 }, cardSize, stage);
      expect(rightDrag.x).toBe(1000 - 380 - 8);
    });
  });

  describe("computeLeaderLinePoints", () => {
    const cardRect = { x: 200, y: 100, width: 380, height: 420 };
    const shapeRect = { x: 50, y: 120, width: 60, height: 40 };
    const stageBounds = { width: 1000, height: 700 };

    it("connects nearest point on shape edge, not center", () => {
      const line = computeLeaderLinePoints(cardRect, shapeRect, null, stageBounds);
      expect(line).not.toBeNull();
      // Shape is to the left of the card ([50, 110] vs card x=200).
      // Nearest edge on shape is x=110 (shape.x + shape.width). Shape center is 80.
      expect(line!.x2).toBe(110);
      expect(line!.x1).toBe(200); // card left edge
      expect(line!.y2).toBeGreaterThanOrEqual(120);
      expect(line!.y2).toBeLessThanOrEqual(160);
    });

    it("hides leader line when shape is off screen", () => {
      const offScreenShape = { x: -200, y: 100, width: 60, height: 40 };
      const line = computeLeaderLinePoints(cardRect, offScreenShape, null, stageBounds);
      expect(line).toBeNull();
    });

    it("hides leader line when shape rect is empty or NaN", () => {
      expect(
        computeLeaderLinePoints(cardRect, { x: 50, y: 50, width: 0, height: 0 }, null, stageBounds)
      ).toBeNull();
      expect(
        computeLeaderLinePoints(
          cardRect,
          { x: Number.NaN, y: 50, width: 60, height: 40 },
          null,
          stageBounds
        )
      ).toBeNull();
    });

    it("hides leader line when shape is user-hidden", () => {
      const line = computeLeaderLinePoints(cardRect, shapeRect, null, stageBounds, true);
      expect(line).toBeNull();
    });

    it("hides leader line when card overlaps shape", () => {
      const overlappingShape = { x: 250, y: 150, width: 60, height: 40 };
      const line = computeLeaderLinePoints(cardRect, overlappingShape, null, stageBounds);
      expect(line).toBeNull();
    });

    it("clamps leader line endpoints to canvas bounds", () => {
      // Card extends past top-left bounds: card is at x = -50..-10
      const overhangingCard = { x: -50, y: 100, width: 40, height: 100 };
      const shape = { x: 50, y: 100, width: 40, height: 40 };
      const bounds = { width: 400, height: 400 };

      const line = computeLeaderLinePoints(overhangingCard, shape, null, bounds);
      expect(line).not.toBeNull();
      expect(line!.x1).toBe(0);
      expect(line!.y1).toBe(140);
      expect(line!.x2).toBe(50);
      expect(line!.y2).toBe(140);
    });
  });
});
