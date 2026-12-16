/**
 * Utility functions for calculating non-overlapping positions for shapes and files
 * on the blueprint canvas.
 */

import type { OrnateShapeObject } from "@/ornate";

/**
 * Represents a bounding box with position and dimensions
 */
interface BoundingBox {
  x: number;
  y: number;
  width: number;
  height: number;
}

/**
 * Default dimensions for new files when dimensions are not yet known
 */
const DEFAULT_FILE_WIDTH = 800;
const DEFAULT_FILE_HEIGHT = 600;

/**
 * Height of the file name label displayed above each file
 * Matches the visual label implementation in file-url.ts (40px total height)
 */
const FILE_LABEL_HEIGHT = 40;

/**
 * Spacing between files to prevent them from being placed directly adjacent
 */
const SPACING = 100;

/**
 * Grid size for positioning - files will be positioned at multiples of this value
 */
const GRID_SIZE = 100;

/**
 * Extracts bounding boxes from existing shapes
 * For FILE_URL shapes (files), accounts for the file name label height above the file
 */
function extractBoundingBoxes(shapes: OrnateShapeObject[]): BoundingBox[] {
  const boxes: BoundingBox[] = [];

  for (const shape of shapes) {
    if (!shape.attrs) continue;

    const x = shape.attrs.x || 0;
    const y = shape.attrs.y || 0;
    const scaleX = shape.attrs.scaleX || 1;
    const scaleY = shape.attrs.scaleY || 1;

    let width = 0;
    let height = 0;
    let isFile = false;

    // Handle FILE_URL shapes (Groups with children containing dimensions)
    if (shape.attrs.type === "FILE_URL") {
      isFile = true;
      width = (shape.attrs.width || 0) * scaleX;
      height = (shape.attrs.height || 0) * scaleY;

      // If no dimensions on group, check children
      if ((width === 0 || height === 0) && shape.children && shape.children.length > 0) {
        const firstChild =
          typeof shape.children[0] === "string" ? JSON.parse(shape.children[0]) : shape.children[0];

        if (firstChild?.attrs?.width && firstChild?.attrs?.height) {
          width = firstChild.attrs.width * scaleX;
          height = firstChild.attrs.height * scaleY;
        }
      }

      // Use defaults if still no dimensions
      if (width === 0) width = DEFAULT_FILE_WIDTH;
      if (height === 0) height = DEFAULT_FILE_HEIGHT;
    }
    // Handle Circle/Ellipse shapes
    else if (shape.className === "Circle" || shape.className === "Ellipse") {
      const radius = shape.attrs.radius || 0;
      const radiusX = shape.attrs.radiusX || radius;
      const radiusY = shape.attrs.radiusY || radius;
      width = radiusX * 2 * scaleX;
      height = radiusY * 2 * scaleY;
    }
    // Handle other shapes (Rect, etc.)
    else if (shape.attrs.width !== undefined && shape.attrs.height !== undefined) {
      width = shape.attrs.width * scaleX;
      height = shape.attrs.height * scaleY;
    }

    // Only add if we have valid dimensions
    if (width > 0 && height > 0) {
      // For files, account for the label height above the file
      // The label is positioned above the file (at y - FILE_LABEL_HEIGHT)
      // so we need to expand the bounding box upward to include the label
      if (isFile) {
        boxes.push({
          x,
          y: y - FILE_LABEL_HEIGHT,
          width,
          height: height + FILE_LABEL_HEIGHT,
        });
      } else {
        boxes.push({ x, y, width, height });
      }
    }
  }

  return boxes;
}

/**
 * Checks if two bounding boxes overlap (with spacing buffer)
 */
function boxesOverlap(box1: BoundingBox, box2: BoundingBox, spacing: number = SPACING): boolean {
  return !(
    box1.x + box1.width + spacing < box2.x ||
    box2.x + box2.width + spacing < box1.x ||
    box1.y + box1.height + spacing < box2.y ||
    box2.y + box2.height + spacing < box1.y
  );
}

/**
 * Calculates a non-overlapping position for a new file/shape
 *
 * @param existingShapes - Array of existing shapes on the canvas
 * @param newWidth - Width of the new file (optional, uses default if not provided)
 * @param newHeight - Height of the new file (optional, uses default if not provided)
 * @returns Position {x, y} where the new file can be placed without overlapping
 */
export function calculateNonOverlappingPosition(
  existingShapes: OrnateShapeObject[],
  newWidth: number = DEFAULT_FILE_WIDTH,
  newHeight: number = DEFAULT_FILE_HEIGHT
): { x: number; y: number } {
  // If no existing shapes, start at origin with some offset
  if (!existingShapes || existingShapes.length === 0) {
    return { x: SPACING, y: SPACING };
  }

  const existingBoxes = extractBoundingBoxes(existingShapes);

  // If no valid boxes were extracted, start at origin
  if (existingBoxes.length === 0) {
    return { x: SPACING, y: SPACING };
  }

  // Strategy: Try positions in a grid pattern, expanding outward
  // Start with positions to the right and below existing content

  // Find the bounds of existing content
  const maxX = Math.max(...existingBoxes.map((box) => box.x + box.width));
  const maxY = Math.max(...existingBoxes.map((box) => box.y + box.height));
  const minX = Math.min(...existingBoxes.map((box) => box.x));
  const minY = Math.min(...existingBoxes.map((box) => box.y));

  // Try positions in order of preference:
  // 1. To the right of existing content
  // 2. Below existing content
  // 3. In a grid pattern expanding outward

  const candidatePositions: { x: number; y: number }[] = [];

  // Position 1: To the right of the rightmost item
  candidatePositions.push({
    x: Math.ceil((maxX + SPACING) / GRID_SIZE) * GRID_SIZE,
    y: Math.ceil(minY / GRID_SIZE) * GRID_SIZE || SPACING,
  });

  // Position 2: Below the bottommost item
  candidatePositions.push({
    x: Math.ceil(minX / GRID_SIZE) * GRID_SIZE || SPACING,
    y: Math.ceil((maxY + SPACING) / GRID_SIZE) * GRID_SIZE,
  });

  // Position 3: Grid search expanding outward
  const searchRadius = 5; // Check up to 5 grid positions in each direction
  for (let row = 0; row <= searchRadius; row++) {
    for (let col = 0; col <= searchRadius; col++) {
      candidatePositions.push({
        x: col * GRID_SIZE + SPACING,
        y: row * GRID_SIZE + SPACING,
      });
    }
  }

  // Test each candidate position for overlap
  const newBox: BoundingBox = {
    x: 0,
    y: 0,
    width: newWidth,
    height: newHeight,
  };

  for (const position of candidatePositions) {
    newBox.x = position.x;
    newBox.y = position.y;

    // Check if this position overlaps with any existing box
    const hasOverlap = existingBoxes.some((existingBox) => boxesOverlap(newBox, existingBox));

    if (!hasOverlap) {
      return position;
    }
  }

  // Fallback: If all positions overlap (unlikely), place far to the right
  return {
    x: Math.ceil((maxX + SPACING * 2) / GRID_SIZE) * GRID_SIZE,
    y: SPACING,
  };
}

/**
 * Calculates positions for multiple files at once, ensuring none overlap
 *
 * @param existingShapes - Array of existing shapes on the canvas
 * @param count - Number of positions to calculate
 * @param width - Width for each file
 * @param height - Height for each file
 * @returns Array of positions
 */
export function calculateMultipleNonOverlappingPositions(
  existingShapes: OrnateShapeObject[],
  count: number,
  width: number = DEFAULT_FILE_WIDTH,
  height: number = DEFAULT_FILE_HEIGHT
): Array<{ x: number; y: number }> {
  const positions: Array<{ x: number; y: number }> = [];
  const allShapes = [...existingShapes];

  for (let i = 0; i < count; i++) {
    const position = calculateNonOverlappingPosition(allShapes, width, height);
    positions.push(position);

    // Add a temporary shape at this position so the next calculation accounts for it
    allShapes.push({
      className: "Rect",
      attrs: {
        id: `temp-${i}`,
        x: position.x,
        y: position.y,
        width,
        height,
      },
      children: [],
    });
  }

  return positions;
}
