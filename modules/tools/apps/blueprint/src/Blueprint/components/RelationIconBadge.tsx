export type RelationBadgeConfig = {
  icon: "briefcase" | "bell" | "flag" | "warning";
  count?: number;
  showCount?: boolean;
  fill: string;
};

export type RelationIconPosition = {
  x: number;
  y: number;
  shapeWidth: number;
  shapeHeight: number;
};

/**
 * Calculate positions for multiple relation badges on a shape.
 * Distributes icons horizontally along the top-right edge.
 */
export function calculateBadgePositions(
  basePosition: { x: number; y: number },
  shapeWidth: number,
  shapeHeight: number,
  badgeCount: number
): RelationIconPosition[] {
  const badgeSize = 24;
  const spacing = 6;
  const totalWidth = badgeCount * badgeSize + (badgeCount - 1) * spacing;
  const startX = basePosition.x + shapeWidth / 2 - totalWidth / 2;

  return Array.from({ length: badgeCount }).map((_, i) => ({
    x: startX + i * (badgeSize + spacing),
    y: basePosition.y - shapeHeight / 2 + 8,
    shapeWidth,
    shapeHeight,
  }));
}

/**
 * Determine if icon should be visible based on zoom level.
 * Hide below min zoom to avoid clutter on zoomed-out views.
 */
export function shouldShowIcon(zoomLevel: number, minZoomThreshold = 0.5): boolean {
  return zoomLevel >= minZoomThreshold;
}

/**
 * Placeholder for RelationIconBadge rendering.
 * Full Konva-based rendering would be implemented in Blueprint.tsx
 * when integrating with the canvas shape rendering pipeline.
 * For now, icons are managed via badge data structures that can be passed
 * to any rendering system (Konva, SVG overlay, etc.)
 */
export type RelationIconBadgeProps = RelationBadgeConfig &
  RelationIconPosition & {
    onClick?: () => void;
    isHovered?: boolean;
  };
