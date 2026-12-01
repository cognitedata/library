/**
 * Canvas Constants
 */

export const DEFAULT_CANVAS_DIMENSIONS = {
  x: 0,
  y: 0,
  width: 600,
  height: 400,
  maxWidth: 600,
  maxHeight: 600,
} as const;

export const DEFAULT_USER_ID = 'work-package-generator';

/**
 * CanvasAnnotation.annotationType written to DMS (matches Fusion instances POST).
 */
export const STICKY_NOTE_ANNOTATION_TYPE = 'stickyAnnotation' as const;

/** Plain text label overlay (Fusion Text tool — no sticky background). */
export const TEXT_ANNOTATION_TYPE = 'textAnnotation' as const;

/** Legacy wire/CRDT alias — deserialize only; prefer `textAnnotation` on write. */
export const TEXT_ANNOTATION_LEGACY_TYPE = 'text' as const;

export const DEFAULT_TEXT_FONT_SIZE = '36px';
export const DEFAULT_TEXT_FILL = 'rgb(0, 0, 0)';
export const DEFAULT_TEXT_Z_INDEX = 2;

/** Default sticky note appearance when not overridden on CanvasItem.properties.style */
export const DEFAULT_STICKY_NOTE_STYLE = {
  color: 'black',
  padding: 4,
  lineHeight: 1.2,
  borderColor: 'rgba(83, 88, 127, 0.24)',
  borderWidth: 2,
  backgroundColor: 'rgb(255, 220, 127)',
  borderRadius: 4,
} as const;

export const DEFAULT_STICKY_NOTE_Z_INDEX = 3;

/**
 * CanvasAnnotation.annotationType for bounding-box shapes (matches Fusion instances POST).
 */
export const BOX_ANNOTATION_TYPE = 'rectangleAnnotation' as const;

export const DEFAULT_BOX_STYLE = {
  stroke: 'rgba(83, 88, 127, 0.5)',
  strokeWidth: 2,
  fill: 'rgba(83, 88, 127, 0.06)',
} as const;

export const DEFAULT_BOX_Z_INDEX = 1;

/** Draw order for FDM instance cards (nested `properties.zIndex` on upsert). */
export const DEFAULT_FDM_CARD_Z_INDEX = 2;

export function defaultFdmCardProperties(): { zIndex: number } {
  return { zIndex: DEFAULT_FDM_CARD_Z_INDEX };
}

/** Notification timeline cards — above RCA stickies (3) if bands overlap vertically. */
export const NOTIFICATION_FDM_Z_INDEX = 4;

/** Section title text label — above timeline notification cards. */
export const NOTIFICATION_TIMELINE_TITLE_Z_INDEX = 5;

/** RCA pathway title — green 72px label above each 5-whys column group. */
export const RCA_HYPOTHESIS_LABEL_FONT_SIZE = '72px';
export const RCA_HYPOTHESIS_LABEL_FILL = 'rgb(0, 128, 0)';
export const RCA_HYPOTHESIS_LABEL_Z_INDEX = 5;

/** RCA summary body inside each hypothesis box — Fusion text labels use px strings (24pt ≈ 32px). */
export const RCA_SUMMARY_FONT_SIZE = '32px';
export const RCA_SUMMARY_Z_INDEX = 4;

/**
 * CanvasAnnotation.annotationType for lines and arrows (matches Fusion instances POST).
 */
export const POLYLINE_ANNOTATION_TYPE = 'polylineAnnotation' as const;

export const DEFAULT_POLYLINE_Z_INDEX = 4;

export const DEFAULT_RCA_STEP_ARROW_STYLE = {
  stroke: '#4A67FB',
  strokeWidth: 12,
  shouldEnableStrokeScale: true,
  lineType: 'straight',
} as const;

/**
 * When false, RCA canvas population skips CanvasAnnotation sticky notes (FDM cards only).
 */
export const ENABLE_RCA_CANVAS_STICKY_NOTES = true;
