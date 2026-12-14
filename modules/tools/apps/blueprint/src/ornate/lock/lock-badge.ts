import Konva from "konva";

import { placeDecorationAboveHost, stackingNodeOf } from "../arrange/arrange";
import { isUserHidden } from "../visibility";

/**
 * Lock badge: a small padlock at the top-left corner of every locked node.
 *
 * A badge is a decoration of its host (`decorationOf`, kept directly above it) and is never saved
 * (`preventSerialize`). It measures its host each time the layer draws, so it follows pans, zooms,
 * drags, cascades and undo without listeners, keeps the same size on screen, and draws nothing
 * while its host is hidden, on another page or no longer locked. `syncLockBadges` only adds and
 * removes badges. The check is generic on `attrs.locked`, so any lockable node gets the same badge.
 */

export const LOCK_BADGE_NAME = "lock-badge";
/** Tooltip of a badge. */
export const LOCK_BADGE_LABEL = "Locked";
/** Badge size on screen, at any zoom. */
export const LOCK_BADGE_SIZE_PX = 14;
/** Distance on screen from the host's top-left corner. */
export const LOCK_BADGE_INSET_PX = 4;
/** The padlock is drawn on this grid and scaled to the badge size. */
const BADGE_GRID = 20;
/** Above the host's other decorations (rule tint 0, time series value text 1). */
const LOCK_BADGE_RANK = 2;
/** Same depth `buildNodeIndex` looks into nested groups. */
const MAX_DEPTH = 4;

type BadgeTarget = {
  host: Konva.Node;
  /** Document the host sits on when it belongs to one page of it. */
  document?: Konva.Node;
};

const targets = new WeakMap<Konva.Node, BadgeTarget>();
/** Badges per layer, so a hover check never walks every shape on the canvas. */
const badgesOf = new WeakMap<Konva.Layer, Set<Konva.Node>>();

/** Locked nodes in `container` (documents' own content and non-saved nodes are never lockable). */
function lockedNodesIn(
  container: Konva.Container,
  depth = 0,
  out: Konva.Node[] = []
): Konva.Node[] {
  for (const child of container.getChildren()) {
    if (child.attrs.preventSerialize) continue;
    if (child.attrs.locked === true) out.push(child);
    if (child instanceof Konva.Container && child.attrs.type !== "FILE_URL" && depth < MAX_DEPTH) {
      lockedNodesIn(child, depth + 1, out);
    }
  }
  return out;
}

/** Badges still on `layer` (a reset or a host's removal can take them off without telling us). */
function lockBadgesIn(layer: Konva.Layer): Konva.Node[] {
  const badges = badgesOf.get(layer);
  if (!badges) return [];
  for (const badge of badges) {
    if (badge.getParent() !== layer) badges.delete(badge);
  }
  return [...badges];
}

/** The layer's top-level nodes by id (the first one wins), built once per sync. */
function topLevelById(layer: Konva.Layer): Map<string, Konva.Node> {
  const byId = new Map<string, Konva.Node>();
  for (const child of layer.getChildren()) {
    const id = child.id();
    if (id && !byId.has(id)) byId.set(id, child);
  }
  return byId;
}

function documentOf(host: Konva.Node, byId: Map<string, Konva.Node>): Konva.Node | undefined {
  const documentId = host.attrs.parentFileId;
  if (documentId === undefined || documentId === null || documentId === "") return undefined;
  return byId.get(String(documentId));
}

function isOnCurrentPage(target: BadgeTarget): boolean {
  const page = Number(target.host.attrs.pageNumber);
  const current = Number(target.document?.attrs.PDFCurrentPage);
  return !Number.isFinite(page) || !Number.isFinite(current) || page === current;
}

function isShown(target: BadgeTarget, layer: Konva.Layer): boolean {
  const { host } = target;
  if (host.attrs.locked !== true || host.getLayer() !== layer) return false;
  if (isUserHidden(host) || !host.isVisible()) return false;
  return isOnCurrentPage(target);
}

/** The badge's box in `layer` coordinates: at the host's top-left corner, a fixed size on screen. */
export function lockBadgeRect(
  host: Konva.Node,
  layer: Konva.Layer
): { x: number; y: number; size: number } {
  // A document is laid out from its origin; its title sits above it, outside the sheet.
  const local = host instanceof Konva.Shape ? host.getSelfRect() : { x: 0, y: 0 };
  const corner = host.getAbsoluteTransform(layer).point({ x: local.x, y: local.y });
  const unit = 1 / (Math.abs(layer.getAbsoluteScale().x) || 1);
  if (host.attrs.type !== "FILE_URL") {
    const bounds = host.getClientRect({ relativeTo: layer });
    const size = LOCK_BADGE_SIZE_PX * unit;
    if (Math.min(bounds.width, bounds.height) < 2 * size) {
      return { x: bounds.x + LOCK_BADGE_INSET_PX * unit, y: bounds.y - size - 2 * unit, size };
    }
  }
  return {
    x: corner.x + LOCK_BADGE_INSET_PX * unit,
    y: corner.y + LOCK_BADGE_INSET_PX * unit,
    size: LOCK_BADGE_SIZE_PX * unit,
  };
}

function roundedRectPath(
  context: Konva.Context,
  x: number,
  y: number,
  width: number,
  height: number,
  radius: number
): void {
  context.moveTo(x + radius, y);
  context.lineTo(x + width - radius, y);
  context.arc(x + width - radius, y + radius, radius, (Math.PI * 3) / 2, 0, false);
  context.lineTo(x + width, y + height - radius);
  context.arc(x + width - radius, y + height - radius, radius, 0, Math.PI / 2, false);
  context.lineTo(x + radius, y + height);
  context.arc(x + radius, y + height - radius, radius, Math.PI / 2, Math.PI, false);
  context.lineTo(x, y + radius);
  context.arc(x + radius, y + radius, radius, Math.PI, (Math.PI * 3) / 2, false);
}

/** Padlock on a white tile, drawn on a `BADGE_GRID`-unit grid scaled to the badge size. */
function drawLockBadge(context: Konva.Context, badge: Konva.Shape): void {
  const target = targets.get(badge);
  const layer = badge.getLayer();
  if (!target || !layer || !isShown(target, layer)) return;
  const { x, y, size } = lockBadgeRect(target.host, layer);
  const u = size / BADGE_GRID;
  // One screen pixel, so the outline and the shackle stay crisp at the small size.
  const px = size / LOCK_BADGE_SIZE_PX;

  context.beginPath();
  roundedRectPath(context, x, y, size, size, 4 * u);
  context.closePath();
  context.setAttr("fillStyle", "#FFFFFF");
  context.fill();
  context.setAttr("lineWidth", px);
  context.setAttr("strokeStyle", "rgba(0, 0, 0, 0.25)");
  context.stroke();

  context.beginPath();
  context.moveTo(x + 6.75 * u, y + 10 * u);
  context.lineTo(x + 6.75 * u, y + 8 * u);
  context.arc(x + 10 * u, y + 8 * u, 3.25 * u, Math.PI, 0, false);
  context.lineTo(x + 13.25 * u, y + 10 * u);
  context.setAttr("lineWidth", Math.max(1.6 * u, 1.25 * px));
  context.setAttr("strokeStyle", "#333333");
  context.stroke();

  context.beginPath();
  roundedRectPath(context, x + 5 * u, y + 9.5 * u, 10 * u, 7 * u, 1.5 * u);
  context.closePath();
  context.setAttr("fillStyle", "#333333");
  context.fill();
}

function createLockBadge(target: BadgeTarget, layer: Konva.Layer): Konva.Shape {
  const badge = new Konva.Shape({
    name: LOCK_BADGE_NAME,
    listening: false,
    preventSerialize: true,
    unselectable: true,
    perfectDrawEnabled: false,
    decorationOf: target.host.id(),
    decorationRank: LOCK_BADGE_RANK,
    sceneFunc: drawLockBadge,
  });
  targets.set(badge, target);
  layer.add(badge);
  const badges = badgesOf.get(layer);
  if (badges) badges.add(badge);
  else badgesOf.set(layer, new Set([badge]));
  return badge;
}

/**
 * One badge per locked node of `layer`; badges whose host is gone or unlocked are removed. Runs
 * on every save, so it only redraws when a badge came or went.
 */
export function syncLockBadges(layer: Konva.Layer): void {
  const hosts = lockedNodesIn(layer);
  const hostSet = new Set(hosts);
  const byId = topLevelById(layer);
  const badgeOf = new Map<Konva.Node, Konva.Node>();
  let changed = false;
  for (const badge of lockBadgesIn(layer)) {
    const host = targets.get(badge)?.host;
    if (host && hostSet.has(host) && !badgeOf.has(host)) {
      badgeOf.set(host, badge);
    } else {
      badge.destroy();
      changed = true;
    }
  }
  for (const host of hosts) {
    const target: BadgeTarget = { host, document: documentOf(host, byId) };
    let badge = badgeOf.get(host);
    if (badge) {
      targets.set(badge, target);
    } else {
      badge = createLockBadge(target, layer);
      changed = true;
    }
    placeDecorationAboveHost(badge, stackingNodeOf(host, layer));
  }
  if (changed) layer.batchDraw();
}

export function removeLockBadges(layer: Konva.Layer): void {
  const badges = lockBadgesIn(layer);
  for (const badge of badges) badge.destroy();
  if (badges.length > 0) layer.batchDraw();
}

/** True when `point` (in `layer` coordinates) is on a badge that is showing. */
export function isPointOnLockBadge(layer: Konva.Layer, point: { x: number; y: number }): boolean {
  return lockBadgesIn(layer).some((badge) => {
    const target = targets.get(badge);
    if (!target || !isShown(target, layer)) return false;
    const { x, y, size } = lockBadgeRect(target.host, layer);
    return point.x >= x && point.x <= x + size && point.y >= y && point.y <= y + size;
  });
}
