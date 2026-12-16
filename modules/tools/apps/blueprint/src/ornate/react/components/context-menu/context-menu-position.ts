export const CONTEXT_MENU_DEFAULT_HEIGHT = 36;
export const CONTEXT_MENU_GAP = 4;

type Box = { x: number; y: number; width: number; height: number };

/** Top-left of the menu: above the selection, or below it when there is no room above. */
export function contextMenuPosition(
  box: Box,
  menuHeight: number = CONTEXT_MENU_DEFAULT_HEIGHT,
  gap: number = CONTEXT_MENU_GAP
): { x: number; y: number; placement: "above" | "below" } {
  const above = box.y - menuHeight - gap;
  if (above >= 0) return { x: box.x, y: above, placement: "above" };
  return { x: box.x, y: box.y + box.height + gap, placement: "below" };
}
