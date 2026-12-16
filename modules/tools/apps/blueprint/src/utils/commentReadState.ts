const PREFIX_SHAPE = "bp_comment_seen_shape_";
const PREFIX_BLUEPRINT = "bp_comment_seen_bp_";
const PREFIX_COMMENT_ACK = "bp_comment_ack_";
const ACTIVITY_LAST_CHECKED = "bp_comment_activity_last_checked";

/** Session: open comment panel for this shape after navigating from activity feed */
export const PENDING_COMMENT_SHAPE_SESSION_KEY = "bp_pending_comment_shape";

/** Map key for blueprint-level comment threads (no shape id). Keep in sync with DMS grouping. */
export const BLUEPRINT_LEVEL_COMMENT_MAP_KEY = "__blueprint__";

export function markShapeSeen(blueprintId: string, shapeId: string, timestampMs: number): void {
  try {
    localStorage.setItem(`${PREFIX_SHAPE}${blueprintId}_${shapeId}`, String(timestampMs));
  } catch {
    /* ignore quota */
  }
}

export function getLastSeenShape(blueprintId: string, shapeId: string): number | null {
  try {
    const v = localStorage.getItem(`${PREFIX_SHAPE}${blueprintId}_${shapeId}`);
    if (!v) return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}

export function markBlueprintCommentsSeen(blueprintId: string, timestampMs: number): void {
  try {
    localStorage.setItem(`${PREFIX_BLUEPRINT}${blueprintId}`, String(timestampMs));
  } catch {
    /* ignore */
  }
}

export function getBlueprintCommentsLastSeen(blueprintId: string): number | null {
  try {
    const v = localStorage.getItem(`${PREFIX_BLUEPRINT}${blueprintId}`);
    if (!v) return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}

export function getActivityLastChecked(): number {
  try {
    const v = localStorage.getItem(ACTIVITY_LAST_CHECKED);
    if (!v) return 0;
    const n = Number(v);
    return Number.isFinite(n) ? n : 0;
  } catch {
    return 0;
  }
}

export function markActivityChecked(): void {
  try {
    localStorage.setItem(ACTIVITY_LAST_CHECKED, String(Date.now()));
  } catch {
    /* ignore */
  }
}

/** Homepage Recent comments: user explicitly acknowledged this comment (per device). */
export function markCommentAcknowledged(commentExternalId: string): void {
  try {
    localStorage.setItem(`${PREFIX_COMMENT_ACK}${commentExternalId}`, String(Date.now()));
  } catch {
    /* ignore quota */
  }
}

export function isCommentAcknowledged(commentExternalId: string): boolean {
  try {
    return localStorage.getItem(`${PREFIX_COMMENT_ACK}${commentExternalId}`) !== null;
  } catch {
    return false;
  }
}
