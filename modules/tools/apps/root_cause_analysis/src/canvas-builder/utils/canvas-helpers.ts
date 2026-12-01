/**
 * Canvas Helper Utilities
 * Build canvas node and edge structures for CDF upsert
 */

import {
  BOX_ANNOTATION_TYPE,
  DEFAULT_BOX_STYLE,
  DEFAULT_BOX_Z_INDEX,
  DEFAULT_CANVAS_DIMENSIONS,
  DEFAULT_POLYLINE_Z_INDEX,
  DEFAULT_STICKY_NOTE_STYLE,
  DEFAULT_STICKY_NOTE_Z_INDEX,
  DEFAULT_TEXT_FILL,
  DEFAULT_TEXT_FONT_SIZE,
  DEFAULT_TEXT_Z_INDEX,
  POLYLINE_ANNOTATION_TYPE,
  STICKY_NOTE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_LEGACY_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '../constants';
import type { CanvasConfig, CanvasItem } from '../types';

import type { CanvasItemPlacement } from './canvas-context';
import { generateUuid } from './uuid';

function buildPolylineNodeProperties(
  nodeId: string,
  nested: Record<string, unknown>,
  overlayContainerId?: string | null,
): Record<string, unknown> {
  const { zIndex, style, ...rest } = nested;
  const mergedStyle =
    style && typeof style === 'object' && !Array.isArray(style)
      ? style
      : { stroke: '#4A67FB', strokeWidth: 2 };

  return {
    id: nodeId,
    annotationType: POLYLINE_ANNOTATION_TYPE,
    containerId: overlayContainerId ?? null,
    isDraggable: true,
    isResizable: true,
    isSelectable: true,
    properties: {
      ...rest,
      style: mergedStyle,
      zIndex: typeof zIndex === 'number' ? zIndex : DEFAULT_POLYLINE_Z_INDEX,
    },
  };
}

function buildBoxAnnotationNodeProperties(
  nodeId: string,
  nested: Record<string, unknown>,
): Record<string, unknown> {
  const { style, zIndex, ...layout } = nested;
  const mergedStyle =
    style && typeof style === 'object' && !Array.isArray(style)
      ? { ...DEFAULT_BOX_STYLE, ...(style as Record<string, unknown>) }
      : { ...DEFAULT_BOX_STYLE };

  return {
    id: nodeId,
    annotationType: BOX_ANNOTATION_TYPE,
    containerId: null,
    isDraggable: true,
    isResizable: true,
    isSelectable: true,
    properties: {
      ...layout,
      style: mergedStyle,
      zIndex: typeof zIndex === 'number' ? zIndex : DEFAULT_BOX_Z_INDEX,
    },
  };
}

function buildStickyNoteNodeProperties(
  nodeId: string,
  nested: Record<string, unknown>,
): Record<string, unknown> {
  const { style, zIndex, ...layout } = nested;
  const mergedStyle =
    style && typeof style === 'object' && !Array.isArray(style)
      ? { ...DEFAULT_STICKY_NOTE_STYLE, ...(style as Record<string, unknown>) }
      : { ...DEFAULT_STICKY_NOTE_STYLE };

  return {
    id: nodeId,
    annotationType: STICKY_NOTE_ANNOTATION_TYPE,
    containerId: null,
    isDraggable: true,
    isResizable: true,
    isSelectable: true,
    properties: {
      ...layout,
      style: mergedStyle,
      zIndex: typeof zIndex === 'number' ? zIndex : DEFAULT_STICKY_NOTE_Z_INDEX,
    },
  };
}

function buildTextAnnotationNodeProperties(
  nodeId: string,
  nested: Record<string, unknown>,
  overlayContainerId?: string | null,
): Record<string, unknown> {
  const { style, zIndex, ...layout } = nested;
  const baseStyle =
    style && typeof style === 'object' && !Array.isArray(style)
      ? (style as Record<string, unknown>)
      : {};
  const mergedStyle = {
    fontSize: baseStyle.fontSize ?? DEFAULT_TEXT_FONT_SIZE,
    ...(baseStyle.fill !== undefined
      ? { fill: baseStyle.fill }
      : { fill: DEFAULT_TEXT_FILL }),
    ...(baseStyle.lineHeight !== undefined
      ? { lineHeight: baseStyle.lineHeight }
      : {}),
  };

  return {
    id: nodeId,
    annotationType: TEXT_ANNOTATION_TYPE,
    containerId: overlayContainerId ?? null,
    isDraggable: true,
    isResizable: true,
    isSelectable: true,
    properties: {
      ...layout,
      style: mergedStyle,
      zIndex: typeof zIndex === 'number' ? zIndex : DEFAULT_TEXT_Z_INDEX,
    },
  };
}

function isTextAnnotationType(annotationType: string | undefined): boolean {
  return (
    annotationType === TEXT_ANNOTATION_TYPE ||
    annotationType === TEXT_ANNOTATION_LEGACY_TYPE
  );
}

function generateCanvasItemProperties(
  item: CanvasItem,
  nodeId: string,
): Record<string, unknown> {
  if (!item) return {};

  if (item.type === 'fdmInstance') {
    return {
      id: nodeId,
      containerReferenceType: item.type,
      instanceExternalId: item.instanceExternalId,
      instanceSpace: item.instanceSpace,
      viewExternalId: item.viewExternalId,
      viewSpace: item.viewSpace,
      viewVersion: item.viewVersion,
      label: item.label,
      properties: item.properties || {},
      x: item.x ?? DEFAULT_CANVAS_DIMENSIONS.x,
      y: item.y ?? DEFAULT_CANVAS_DIMENSIONS.y,
      width: item.width ?? DEFAULT_CANVAS_DIMENSIONS.width,
      height: item.height ?? DEFAULT_CANVAS_DIMENSIONS.height,
      maxWidth: item.maxWidth ?? DEFAULT_CANVAS_DIMENSIONS.maxWidth,
      maxHeight: item.maxHeight ?? DEFAULT_CANVAS_DIMENSIONS.maxHeight,
    };
  }

  if (item.type === 'CanvasAnnotation') {
    const nested = item.properties ?? {};

    if (item.annotationType === STICKY_NOTE_ANNOTATION_TYPE) {
      return buildStickyNoteNodeProperties(nodeId, nested);
    }

    if (item.annotationType === POLYLINE_ANNOTATION_TYPE) {
      return buildPolylineNodeProperties(nodeId, nested, item.overlayContainerId);
    }

    if (item.annotationType === BOX_ANNOTATION_TYPE) {
      return buildBoxAnnotationNodeProperties(nodeId, nested);
    }

    if (isTextAnnotationType(item.annotationType)) {
      return buildTextAnnotationNodeProperties(
        nodeId,
        nested,
        item.overlayContainerId,
      );
    }

    return {
      id: nodeId,
      annotationType: item.annotationType,
      properties: nested,
    };
  }

  return {};
}

export function createCanvasNode(
  canvasId: string,
  nodeInstanceId: string,
  item: CanvasItem,
  config: CanvasConfig,
): {
  instanceType: 'node';
  space: string;
  externalId: string;
  sources: Array<{
    source: { type: 'container'; space: string; externalId: string };
    properties: Record<string, unknown>;
  }>;
} | null {
  const props = generateCanvasItemProperties(item, nodeInstanceId);
  if (Object.keys(props).length === 0) return null;

  const nodeExternalId = `${canvasId}_${nodeInstanceId}`;

  return {
    instanceType: 'node',
    space: config.canvasSpaceInstance,
    externalId: nodeExternalId,
    sources: [
      {
        source: {
          type: 'container',
          space: config.canvasSpaceCanvas,
          externalId: item.containerId,
        },
        properties: props,
      },
    ],
  };
}

export function createCanvasEdge(
  canvasId: string,
  nodeInstanceId: string,
  nodeExternalId: string,
  item: CanvasItem,
  config: CanvasConfig,
): {
  instanceType: 'edge';
  space: string;
  externalId: string;
  type: { space: string; externalId: string };
  startNode: { space: string; externalId: string };
  endNode: { space: string; externalId: string };
} {
  return {
    instanceType: 'edge',
    space: config.canvasSpaceInstance,
    externalId: `${canvasId}_${canvasId}_${nodeInstanceId}`,
    type: {
      space: config.canvasSpaceCanvas,
      externalId: `references${item.containerId}`,
    },
    startNode: {
      space: config.canvasSpaceInstance,
      externalId: canvasId,
    },
    endNode: {
      space: config.canvasSpaceInstance,
      externalId: nodeExternalId,
    },
  };
}

export function buildCanvasNodesAndEdges(
  items: CanvasItem[],
  canvasId: string,
  config: CanvasConfig,
): {
  nodes: NonNullable<ReturnType<typeof createCanvasNode>>[];
  edges: ReturnType<typeof createCanvasEdge>[];
  placements: CanvasItemPlacement[];
} {
  const nodes: ReturnType<typeof createCanvasNode>[] = [];
  const edges: ReturnType<typeof createCanvasEdge>[] = [];
  const placements: CanvasItemPlacement[] = [];

  for (const item of items) {
    if (!item) continue;

    const nodeInstanceId = item.nodeInstanceId ?? generateUuid();
    const node = createCanvasNode(canvasId, nodeInstanceId, item, config);
    if (!node) continue;

    const edge = createCanvasEdge(
      canvasId,
      nodeInstanceId,
      node.externalId,
      item,
      config,
    );

    nodes.push(node);
    edges.push(edge);
    placements.push({ nodeInstanceId, item });
  }

  return {
    nodes: nodes.filter((node): node is NonNullable<typeof node> => node !== null),
    edges,
    placements,
  };
}
