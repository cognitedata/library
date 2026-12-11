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
	TEXT_ANNOTATION_TYPE,
} from "../constants";
import type { CanvasConfig, CanvasItem } from "../types";

import type { CanvasItemPlacement } from "./canvas-context";

function isPlainRecord(value: unknown): value is Record<string, unknown> {
	return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

interface AnnotationNodeSpec {
	defaultZIndex: number;
	usesOverlayContainer?: boolean;
	resolveStyle: (style: unknown) => Record<string, unknown>;
}

const ANNOTATION_NODE_SPECS: Record<string, AnnotationNodeSpec> = {
	[POLYLINE_ANNOTATION_TYPE]: {
		defaultZIndex: DEFAULT_POLYLINE_Z_INDEX,
		usesOverlayContainer: true,
		resolveStyle: (style) =>
			isPlainRecord(style) ? style : { stroke: "#4A67FB", strokeWidth: 2 },
	},
	[BOX_ANNOTATION_TYPE]: {
		defaultZIndex: DEFAULT_BOX_Z_INDEX,
		resolveStyle: (style) =>
			isPlainRecord(style)
				? { ...DEFAULT_BOX_STYLE, ...style }
				: { ...DEFAULT_BOX_STYLE },
	},
	[STICKY_NOTE_ANNOTATION_TYPE]: {
		defaultZIndex: DEFAULT_STICKY_NOTE_Z_INDEX,
		resolveStyle: (style) =>
			isPlainRecord(style)
				? { ...DEFAULT_STICKY_NOTE_STYLE, ...style }
				: { ...DEFAULT_STICKY_NOTE_STYLE },
	},
	[TEXT_ANNOTATION_TYPE]: {
		defaultZIndex: DEFAULT_TEXT_Z_INDEX,
		usesOverlayContainer: true,
		resolveStyle: (style) => {
			const baseStyle = isPlainRecord(style) ? style : {};
			return {
				fontSize: baseStyle.fontSize ?? DEFAULT_TEXT_FONT_SIZE,
				fill: baseStyle.fill ?? DEFAULT_TEXT_FILL,
				...(baseStyle.lineHeight !== undefined
					? { lineHeight: baseStyle.lineHeight }
					: {}),
			};
		},
	},
};

function generateCanvasItemProperties(
	item: CanvasItem,
	nodeId: string
): Record<string, unknown> {
	if (!item) return {};

	if (item.type === "fdmInstance") {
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

	if (item.type === "CanvasAnnotation") {
		const nested = item.properties ?? {};
		const spec = item.annotationType
			? ANNOTATION_NODE_SPECS[item.annotationType]
			: undefined;

		if (spec) {
			const { style, zIndex, ...layout } = nested;
			return {
				id: nodeId,
				annotationType: item.annotationType,
				containerId: spec.usesOverlayContainer
					? (item.overlayContainerId ?? null)
					: null,
				isDraggable: true,
				isResizable: true,
				isSelectable: true,
				properties: {
					...layout,
					style: spec.resolveStyle(style),
					zIndex: typeof zIndex === "number" ? zIndex : spec.defaultZIndex,
				},
			};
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
	config: CanvasConfig
): {
	instanceType: "node";
	space: string;
	externalId: string;
	sources: Array<{
		source: { type: "container"; space: string; externalId: string };
		properties: Record<string, unknown>;
	}>;
} | null {
	const props = generateCanvasItemProperties(item, nodeInstanceId);
	if (Object.keys(props).length === 0) return null;

	const nodeExternalId = `${canvasId}_${nodeInstanceId}`;

	return {
		instanceType: "node",
		space: config.canvasSpaceInstance,
		externalId: nodeExternalId,
		sources: [
			{
				source: {
					type: "container",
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
	config: CanvasConfig
): {
	instanceType: "edge";
	space: string;
	externalId: string;
	type: { space: string; externalId: string };
	startNode: { space: string; externalId: string };
	endNode: { space: string; externalId: string };
} {
	return {
		instanceType: "edge",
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
	config: CanvasConfig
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

		const nodeInstanceId = item.nodeInstanceId ?? crypto.randomUUID();
		const node = createCanvasNode(canvasId, nodeInstanceId, item, config);
		if (!node) continue;

		const edge = createCanvasEdge(
			canvasId,
			nodeInstanceId,
			node.externalId,
			item,
			config
		);

		nodes.push(node);
		edges.push(edge);
		placements.push({ nodeInstanceId, item });
	}

	return {
		nodes: nodes.filter(
			(node): node is NonNullable<typeof node> => node !== null
		),
		edges,
		placements,
	};
}
