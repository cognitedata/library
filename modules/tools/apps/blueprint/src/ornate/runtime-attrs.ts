/**
 * Attrs the selection and hover wash keeps on a node while it shows. They are runtime state: an
 * export, a save, a history snapshot and a load all leave them out (see `stripRuntimeAttrs` and
 * `HISTORY_IGNORED_ATTRS`).
 */

/** The wash colour a text shows inside its annotation box (rectangles wash their `fill`). */
export const SELECTION_WASH_ATTR = "_selectionWash";
/** `true` while the shape is selected, so a hover leaving does not take the wash off. */
export const DIAGRAM_ANNOTATION_SELECTED_ATTR = "_diagramAnnotationSelected";
/** The fill a rectangle gets back when its wash goes. */
export const HOVER_RESTORE_FILL_ATTR = "_diagramAnnotationHoverRestoreFill";

export const SELECTION_RUNTIME_ATTRS: readonly string[] = [
  SELECTION_WASH_ATTR,
  DIAGRAM_ANNOTATION_SELECTED_ATTR,
  HOVER_RESTORE_FILL_ATTR,
];
