import type Konva from "konva";

import type { CardAttachment, CardPin } from "@/Blueprint/state";

export type StageRect = {
  x: number;
  y: number;
  width: number;
  height: number;
};

type Rect = StageRect;

type CardSize = {
  width: number;
  height: number;
};

/** When the card is larger than the space, `min` wins so its top-left (header) stays visible. */
const clamp = (value: number, min: number, max: number) => Math.max(min, Math.min(max, value));

const rectIntersectionArea = (a: Rect, b: Rect) => {
  const xOverlap = Math.max(0, Math.min(a.x + a.width, b.x + b.width) - Math.max(a.x, b.x));
  const yOverlap = Math.max(0, Math.min(a.y + a.height, b.y + b.height) - Math.max(a.y, b.y));
  return xOverlap * yOverlap;
};

const cardRectAt = (p: { x: number; y: number }, size: CardSize): Rect => ({
  x: p.x,
  y: p.y,
  width: size.width,
  height: size.height,
});

const unionDomRects = (a: DOMRect, b: DOMRect): DOMRect => {
  const left = Math.min(a.left, b.left);
  const top = Math.min(a.top, b.top);
  const right = Math.max(a.right, b.right);
  const bottom = Math.max(a.bottom, b.bottom);
  return new DOMRect(left, top, right - left, bottom - top);
};

/**
 * Horizontal selection chrome (colors, delete, link, …) — `.ornate-context-menu` — in stage coordinates.
 */
export function getSelectionContextMenuRectInStageSpace(stage: Konva.Stage): StageRect | null {
  if (typeof document === "undefined") return null;
  const menu = document.querySelector(".ornate-context-menu");
  const container = typeof stage.container === "function" ? stage.container() : null;
  if (!(menu instanceof HTMLElement) || !(container instanceof HTMLElement)) return null;

  const mr = menu.getBoundingClientRect();
  const cr = container.getBoundingClientRect();
  if (mr.width < 2 || mr.height < 2) return null;

  return {
    x: mr.left - cr.left,
    y: mr.top - cr.top,
    width: mr.width,
    height: mr.height,
  };
}

/** Bounding box of the fixed canvas toolbar (`.ornate-toolbar`) in Konva stage coordinates. */
export function getToolbarDockRectInStageSpace(stage: Konva.Stage): StageRect | null {
  if (typeof document === "undefined") return null;
  const dock = document.querySelector(".ornate-toolbar");
  const container = typeof stage.container === "function" ? stage.container() : null;
  if (!(dock instanceof HTMLElement) || !(container instanceof HTMLElement)) return null;

  const crect = container.getBoundingClientRect();
  let u = dock.getBoundingClientRect();
  for (const child of dock.children) {
    const cr = child.getBoundingClientRect();
    if (cr.width > 0 || cr.height > 0) {
      u = unionDomRects(u, cr);
    }
  }

  return {
    x: u.left - crect.left,
    y: u.top - crect.top,
    width: u.width,
    height: u.height,
  };
}

/** Push the card out of reserved UI regions (tool dock, selection bar, …) while staying inside bounds. */
function nudgeClearOfReservedRegions(
  x: number,
  y: number,
  cardSize: CardSize,
  bounds: Rect,
  reserved: Rect[]
): { x: number; y: number } {
  if (reserved.length === 0) return { x, y };

  let cx = clamp(x, bounds.x, bounds.x + bounds.width - cardSize.width);
  let cy = clamp(y, bounds.y, bounds.y + bounds.height - cardSize.height);
  const gap = 10;

  const cardAt = (px: number, py: number): Rect => ({
    x: px,
    y: py,
    width: cardSize.width,
    height: cardSize.height,
  });

  for (let iter = 0; iter < 40; iter++) {
    let overlapped: Rect | undefined;
    const testCard = cardAt(cx, cy);
    for (const r of reserved) {
      if (rectIntersectionArea(testCard, r) > 0) {
        overlapped = r;
        break;
      }
    }
    if (!overlapped) break;

    const candidates: { x: number; y: number }[] = [
      { x: cx, y: overlapped.y - cardSize.height - gap },
      { x: overlapped.x + overlapped.width + gap, y: cy },
      { x: overlapped.x - cardSize.width - gap, y: cy },
      { x: cx, y: overlapped.y + overlapped.height + gap },
    ];

    let moved = false;
    for (const cand of candidates) {
      const cr = cardAt(cand.x, cand.y);
      if (reserved.some((r) => rectIntersectionArea(cr, r) > 0)) continue;
      if (
        cand.x < bounds.x ||
        cand.y < bounds.y ||
        cand.x + cardSize.width > bounds.x + bounds.width ||
        cand.y + cardSize.height > bounds.y + bounds.height
      ) {
        continue;
      }
      cx = cand.x;
      cy = cand.y;
      moved = true;
      break;
    }
    if (!moved) break;
  }

  return {
    x: clamp(cx, bounds.x, bounds.x + bounds.width - cardSize.width),
    y: clamp(cy, bounds.y, bounds.y + bounds.height - cardSize.height),
  };
}

const computeOverflowArea = (rect: Rect, bounds: Rect) => {
  const left = Math.max(0, bounds.x - rect.x);
  const right = Math.max(0, rect.x + rect.width - (bounds.x + bounds.width));
  const top = Math.max(0, bounds.y - rect.y);
  const bottom = Math.max(0, rect.y + rect.height - (bounds.y + bounds.height));

  return (left + right) * rect.height + (top + bottom) * rect.width;
};

/** Corner of the shape's rectangle a card is measured from. */
export type CardAnchor = CardAttachment["anchor"];

/** Candidate sides in preference order, each with the shape corner its offset is measured from. */
const getCandidateRects = (
  shapeRect: Rect,
  cardSize: CardSize
): (Rect & { anchor: CardAnchor })[] => {
  const gap = 12;
  return [
    {
      x: shapeRect.x + shapeRect.width + gap,
      y: shapeRect.y,
      width: cardSize.width,
      height: cardSize.height,
      anchor: { x: 1, y: 0 },
    },
    {
      x: shapeRect.x - cardSize.width - gap,
      y: shapeRect.y,
      width: cardSize.width,
      height: cardSize.height,
      anchor: { x: 0, y: 0 },
    },
    {
      x: shapeRect.x,
      y: shapeRect.y - cardSize.height - gap,
      width: cardSize.width,
      height: cardSize.height,
      anchor: { x: 0, y: 0 },
    },
    {
      x: shapeRect.x,
      y: shapeRect.y + shapeRect.height + gap,
      width: cardSize.width,
      height: cardSize.height,
      anchor: { x: 0, y: 1 },
    },
  ];
};

const anchorPoint = (rect: Rect, anchor: CardAnchor) => ({
  x: rect.x + anchor.x * rect.width,
  y: rect.y + anchor.y * rect.height,
});

/** Sub-pixel differences are rounding noise, not movement. */
export function samePoint(a: { x: number; y: number }, b: { x: number; y: number }): boolean {
  return Math.abs(a.x - b.x) < 0.01 && Math.abs(a.y - b.y) < 0.01;
}

/** Picks the corner an already-placed card is closest to, for cards that have no attachment yet. */
export function inferAnchor(rect: Rect, position: { x: number; y: number }): CardAnchor {
  return {
    x: position.x >= rect.x + rect.width / 2 ? 1 : 0,
    y: position.y >= rect.y + rect.height / 2 ? 1 : 0,
  };
}

/** Records where `position` sits relative to the `anchor` corner of `rect`. */
export function attachmentFor(
  rect: Rect,
  position: { x: number; y: number },
  anchor: CardAnchor
): CardAttachment {
  const point = anchorPoint(rect, anchor);
  return { anchor, offset: { x: position.x - point.x, y: position.y - point.y } };
}

/** Where a card with this attachment sits when its shape occupies `rect`. */
export function positionFromAttachment(rect: Rect, attachment: CardAttachment) {
  const point = anchorPoint(rect, attachment.anchor);
  return { x: point.x + attachment.offset.x, y: point.y + attachment.offset.y };
}

/** Gap kept between a card and the shape it belongs to. */
export const SHAPE_CLEARANCE = 8;

const visibleArea = (rect: Rect, bounds: Rect) => rectIntersectionArea(rect, bounds);

/**
 * Moves a card that overlaps its shape to a side of the shape where it doesn't. Only the axis along
 * the shape's edge is clamped to the viewport, so the card may extend past the viewport edge rather
 * than cover the shape. Sides with the most visible card area win, then those clear of reserved UI.
 */
export function placeClearOfShape(
  position: { x: number; y: number },
  cardSize: CardSize,
  bounds: Rect,
  shapeRect: Rect,
  reserved: Rect[] = []
): { x: number; y: number; anchor: CardAnchor } | null {
  const zone = inflateStageRect(shapeRect, SHAPE_CLEARANCE);
  const cardAt = (x: number, y: number): Rect => ({
    x,
    y,
    width: cardSize.width,
    height: cardSize.height,
  });
  if (!rectsOverlap(cardAt(position.x, position.y), zone)) return null;

  const alongX = (x: number) => clamp(x, bounds.x, bounds.x + bounds.width - cardSize.width);
  const alongY = (y: number) => clamp(y, bounds.y, bounds.y + bounds.height - cardSize.height);
  const sides: { x: number; y: number; anchor: CardAnchor }[] = [
    { x: zone.x + zone.width, y: alongY(position.y), anchor: { x: 1, y: 0 } },
    { x: zone.x - cardSize.width, y: alongY(position.y), anchor: { x: 0, y: 0 } },
    { x: alongX(position.x), y: zone.y - cardSize.height, anchor: { x: 0, y: 0 } },
    { x: alongX(position.x), y: zone.y + zone.height, anchor: { x: 0, y: 1 } },
  ];

  let best = sides[0];
  let bestScore = Number.NEGATIVE_INFINITY;
  for (const side of sides) {
    const rect = cardAt(side.x, side.y);
    const score =
      visibleArea(rect, bounds) -
      reserved.reduce((sum, r) => sum + rectIntersectionArea(rect, r), 0) * 2;
    if (score > bestScore + 0.5) {
      bestScore = score;
      best = side;
    }
  }
  return best;
}

export const ASSET_CARD_SIZE: CardSize = { width: 320, height: 480 };

export const TIMESERIES_CARD_SIZE: CardSize = { width: 380, height: 620 };

export function inflateStageRect(r: StageRect, pad: number): StageRect {
  return {
    x: r.x - pad,
    y: r.y - pad,
    width: r.width + 2 * pad,
    height: r.height + 2 * pad,
  };
}

export function timeSeriesCardSize(measured?: Partial<CardSize>): CardSize {
  if (measured?.width && measured?.height) {
    return { width: measured.width, height: measured.height };
  }
  return TIMESERIES_CARD_SIZE;
}

export const computeCardPosition = (
  shapeRect: Rect,
  stage: Konva.Stage,
  cardSize: CardSize,
  pinnedCards: CardPin[] = [],
  extraOccupiedRects: StageRect[] = []
): { x: number; y: number; anchor: CardAnchor } => {
  const stageNodes = typeof stage.find === "function" ? stage.find(".drawing, Group") : [];
  const occupiedRects: Rect[] = stageNodes
    .map((node) => node.getClientRect())
    .filter((rect) => rect.width > 0 && rect.height > 0)
    .map((rect) => ({
      x: rect.x,
      y: rect.y,
      width: rect.width,
      height: rect.height,
    }));

  pinnedCards.forEach((card) => {
    occupiedRects.push({
      x: card.position.x,
      y: card.position.y,
      width: cardSize.width,
      height: cardSize.height,
    });
  });

  extraOccupiedRects.forEach((r) => {
    occupiedRects.push({ ...r });
  });

  const toolbarDock = getToolbarDockRectInStageSpace(stage);
  const toolbarAvoid = toolbarDock ? inflateStageRect(toolbarDock, 12) : null;

  const ctxMenuDock = getSelectionContextMenuRectInStageSpace(stage);
  const contextMenuAvoid = ctxMenuDock ? inflateStageRect(ctxMenuDock, 8) : null;

  const uiAvoidRects: Rect[] = [];
  if (toolbarAvoid) {
    occupiedRects.push({ ...toolbarAvoid });
    uiAvoidRects.push(toolbarAvoid);
  }
  if (contextMenuAvoid) {
    occupiedRects.push({ ...contextMenuAvoid });
    uiAvoidRects.push(contextMenuAvoid);
  }

  const margin = 8;
  const bounds: Rect = {
    x: margin,
    y: margin,
    width: Math.max(0, stage.width() - margin * 2),
    height: Math.max(0, stage.height() - margin * 2),
  };

  const candidates = getCandidateRects(shapeRect, cardSize);
  let bestCandidate = candidates[0];
  let bestScore = Number.POSITIVE_INFINITY;

  for (const candidate of candidates) {
    const overlapScore =
      occupiedRects.reduce((sum, rect) => sum + rectIntersectionArea(candidate, rect), 0) +
      computeOverflowArea(candidate, bounds);

    if (overlapScore < bestScore) {
      bestScore = overlapScore;
      bestCandidate = candidate;
    }
  }

  let clampedX = clamp(bestCandidate.x, bounds.x, bounds.x + bounds.width - cardSize.width);
  let clampedY = clamp(bestCandidate.y, bounds.y, bounds.y + bounds.height - cardSize.height);

  if (uiAvoidRects.length > 0) {
    const nudged = nudgeClearOfReservedRegions(clampedX, clampedY, cardSize, bounds, uiAvoidRects);
    clampedX = nudged.x;
    clampedY = nudged.y;
  }

  const relocated = placeClearOfShape(
    { x: clampedX, y: clampedY },
    cardSize,
    bounds,
    shapeRect,
    uiAvoidRects
  );
  if (relocated) return relocated;

  return { x: clampedX, y: clampedY, anchor: bestCandidate.anchor };
};

/**
 * Chooses a side for a card next to `shapeRect` and records it as an attachment. Without a stage
 * (nothing to avoid), the card goes to the right of the shape.
 */
export function placeCard(
  shapeRect: Rect,
  stage: Konva.Stage | undefined,
  cardSize: CardSize,
  pinnedCards: CardPin[] = [],
  extraOccupiedRects: StageRect[] = []
): { position: { x: number; y: number }; attachment: CardAttachment } {
  const { anchor, ...position } = stage
    ? computeCardPosition(shapeRect, stage, cardSize, pinnedCards, extraOccupiedRects)
    : {
        x: shapeRect.x + shapeRect.width + 12,
        y: shapeRect.y,
        anchor: { x: 1, y: 0 } as CardAnchor,
      };
  return { position, attachment: attachmentFor(shapeRect, position, anchor) };
}

/** Returns true when `shapeRect` is at least partially inside the stage viewport and has valid bounds. */
export function isShapeOnScreen(
  shapeRect: Rect,
  stage: { width: () => number; height: () => number } | { width: number; height: number }
): boolean {
  if (
    !Number.isFinite(shapeRect.x) ||
    !Number.isFinite(shapeRect.y) ||
    !Number.isFinite(shapeRect.width) ||
    !Number.isFinite(shapeRect.height) ||
    shapeRect.width <= 0 ||
    shapeRect.height <= 0
  ) {
    return false;
  }
  const stageW = typeof stage.width === "function" ? stage.width() : stage.width;
  const stageH = typeof stage.height === "function" ? stage.height() : stage.height;
  return (
    shapeRect.x + shapeRect.width > 0 &&
    shapeRect.x < stageW &&
    shapeRect.y + shapeRect.height > 0 &&
    shapeRect.y < stageH
  );
}

/**
 * Clamps card position inside the canvas viewport while the shape is on screen, nudging away from
 * toolbars/reserved regions. When the shape is fully off screen, returns rawPosition unchanged so the
 * card follows off screen with it.
 */
export function clampCardPositionToViewport(
  rawPosition: { x: number; y: number },
  cardSize: CardSize,
  stage: Konva.Stage,
  shapeRect?: Rect,
  reservedRegions: Rect[] = []
): { x: number; y: number } {
  if (shapeRect && !isShapeOnScreen(shapeRect, stage)) {
    return rawPosition;
  }

  const margin = 8;
  const stageW = stage.width();
  const stageH = stage.height();
  const bounds: Rect = {
    x: margin,
    y: margin,
    width: Math.max(0, stageW - margin * 2),
    height: Math.max(0, stageH - margin * 2),
  };

  let clampedX = clamp(rawPosition.x, bounds.x, bounds.x + bounds.width - cardSize.width);
  let clampedY = clamp(rawPosition.y, bounds.y, bounds.y + bounds.height - cardSize.height);

  if (reservedRegions.length > 0) {
    const nudged = nudgeClearOfReservedRegions(
      clampedX,
      clampedY,
      cardSize,
      bounds,
      reservedRegions
    );
    clampedX = nudged.x;
    clampedY = nudged.y;
  }

  // A card the user parked on the shape stays there; clamping alone must never put it there.
  if (
    shapeRect &&
    !rectsOverlap(cardRectAt(rawPosition, cardSize), inflateStageRect(shapeRect, SHAPE_CLEARANCE))
  ) {
    const relocated = placeClearOfShape(
      { x: clampedX, y: clampedY },
      cardSize,
      bounds,
      shapeRect,
      reservedRegions
    );
    if (relocated) return { x: relocated.x, y: relocated.y };
  }

  return { x: clampedX, y: clampedY };
}

/** Clamps a user-dragged card position so at least its header stays inside the viewport. */
export function clampDragPosition(
  position: { x: number; y: number },
  cardSize: CardSize,
  stage: { width: () => number; height: () => number } | { width: number; height: number },
  headerHeight = 48,
  margin = 8
): { x: number; y: number } {
  const stageW = typeof stage.width === "function" ? stage.width() : stage.width;
  const stageH = typeof stage.height === "function" ? stage.height() : stage.height;
  const minX = margin;
  const maxX = Math.max(margin, stageW - cardSize.width - margin);
  const minY = margin;
  const maxY = Math.max(margin, stageH - headerHeight - margin);
  return {
    x: clamp(position.x, minX, maxX),
    y: clamp(position.y, minY, maxY),
  };
}

/** Clamps a point to the nearest point on the perimeter or interior of `rect`. */
export function nearestPointOnRect(
  point: { x: number; y: number },
  rect: Rect
): { x: number; y: number } {
  return {
    x: clamp(point.x, rect.x, rect.x + rect.width),
    y: clamp(point.y, rect.y, rect.y + rect.height),
  };
}

/** Checks whether two rectangles intersect. */
export function rectsOverlap(a: Rect, b: Rect): boolean {
  return a.x < b.x + b.width && a.x + a.width > b.x && a.y < b.y + b.height && a.y + a.height > b.y;
}

/**
 * Computes leader line endpoints in stage coordinates between the card and the linked shape.
 * Returns null if the shape is hidden, off screen, empty/NaN, or overlaps the card.
 * Clamps both endpoints to canvas bounds when stageBounds are provided.
 */
export function computeLeaderLinePoints(
  cardRect: Rect,
  shapeRect: Rect | null | undefined,
  linkAnchor: { x: number; y: number } | null | undefined,
  stageBounds: { width: number; height: number } | null | undefined,
  isShapeHidden = false
): { x1: number; y1: number; x2: number; y2: number } | null {
  if (isShapeHidden) return null;

  if (shapeRect) {
    if (
      !Number.isFinite(shapeRect.x) ||
      !Number.isFinite(shapeRect.y) ||
      !Number.isFinite(shapeRect.width) ||
      !Number.isFinite(shapeRect.height) ||
      shapeRect.width <= 0 ||
      shapeRect.height <= 0
    ) {
      return null;
    }

    if (
      stageBounds &&
      (shapeRect.x + shapeRect.width <= 0 ||
        shapeRect.x >= stageBounds.width ||
        shapeRect.y + shapeRect.height <= 0 ||
        shapeRect.y >= stageBounds.height)
    ) {
      return null;
    }

    if (rectsOverlap(cardRect, shapeRect)) {
      return null;
    }

    const cardCenter = {
      x: cardRect.x + cardRect.width / 2,
      y: cardRect.y + cardRect.height / 2,
    };

    let pShape = nearestPointOnRect(cardCenter, shapeRect);
    let pCard = nearestPointOnRect(pShape, cardRect);
    pShape = nearestPointOnRect(pCard, shapeRect);
    pCard = nearestPointOnRect(pShape, cardRect);

    if (stageBounds) {
      pShape = {
        x: clamp(pShape.x, 0, stageBounds.width),
        y: clamp(pShape.y, 0, stageBounds.height),
      };
      pCard = {
        x: clamp(pCard.x, 0, stageBounds.width),
        y: clamp(pCard.y, 0, stageBounds.height),
      };
    }

    const dist = Math.hypot(pCard.x - pShape.x, pCard.y - pShape.y);
    if (dist < 4) return null;

    return {
      x1: pCard.x,
      y1: pCard.y,
      x2: pShape.x,
      y2: pShape.y,
    };
  }

  if (linkAnchor) {
    if (!Number.isFinite(linkAnchor.x) || !Number.isFinite(linkAnchor.y)) return null;

    if (
      stageBounds &&
      (linkAnchor.x < 0 ||
        linkAnchor.x > stageBounds.width ||
        linkAnchor.y < 0 ||
        linkAnchor.y > stageBounds.height)
    ) {
      return null;
    }

    if (
      linkAnchor.x >= cardRect.x &&
      linkAnchor.x <= cardRect.x + cardRect.width &&
      linkAnchor.y >= cardRect.y &&
      linkAnchor.y <= cardRect.y + cardRect.height
    ) {
      return null;
    }

    let pCard = nearestPointOnRect(linkAnchor, cardRect);
    let pAnchor = { ...linkAnchor };

    if (stageBounds) {
      pCard = {
        x: clamp(pCard.x, 0, stageBounds.width),
        y: clamp(pCard.y, 0, stageBounds.height),
      };
      pAnchor = {
        x: clamp(pAnchor.x, 0, stageBounds.width),
        y: clamp(pAnchor.y, 0, stageBounds.height),
      };
    }

    const dist = Math.hypot(pCard.x - pAnchor.x, pCard.y - pAnchor.y);
    if (dist < 4) return null;

    return {
      x1: pCard.x,
      y1: pCard.y,
      x2: pAnchor.x,
      y2: pAnchor.y,
    };
  }

  return null;
}
