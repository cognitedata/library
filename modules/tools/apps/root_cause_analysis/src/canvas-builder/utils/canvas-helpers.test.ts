import { describe, expect, it } from 'vitest';

import {
  BOX_ANNOTATION_TYPE,
  DEFAULT_BOX_STYLE,
  DEFAULT_BOX_Z_INDEX,
  DEFAULT_POLYLINE_Z_INDEX,
  DEFAULT_STICKY_NOTE_STYLE,
  DEFAULT_STICKY_NOTE_Z_INDEX,
  DEFAULT_TEXT_Z_INDEX,
  POLYLINE_ANNOTATION_TYPE,
  STICKY_NOTE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '../constants';
import type { CanvasConfig, CanvasItem } from '../types';

import {
  buildCanvasNodesAndEdges,
  createCanvasEdge,
  createCanvasNode,
} from './canvas-helpers';

import { ASSET_VIEW, FILE_VIEW, TIMESERIES_VIEW } from '@/services/cdfViews';
import { defined } from '@/test/defined';

const config: CanvasConfig = {
  canvasSpaceCanvas: 'canvas-space',
  canvasSpaceInstance: 'instance-space',
  canvasContainerCanvas: 'Canvas',
  canvasInstanceContainerId: 'CanvasInstance',
  canvasAnnotationContainerId: 'CanvasAnnotation',
  assetView: ASSET_VIEW,
  resourceViews: {
    file: FILE_VIEW,
    timeseries: TIMESERIES_VIEW,
  },
};

const fdmItem: CanvasItem = {
  type: 'fdmInstance',
  containerId: 'FileContainer',
  instanceExternalId: 'file-001',
  instanceSpace: 'sp-files',
  viewExternalId: FILE_VIEW.externalId,
  viewSpace: FILE_VIEW.space,
  viewVersion: FILE_VIEW.version,
  label: 'Pump Manual',
  x: 100,
  y: 200,
  width: 300,
  height: 200,
};

const annotationItem: CanvasItem = {
  type: 'CanvasAnnotation',
  containerId: 'AnnotationContainer',
  annotationType: TEXT_ANNOTATION_TYPE,
  properties: {
    text: 'Note here',
    x: 10,
    y: 20,
    style: { fontSize: '36px', fill: 'rgb(0, 0, 0)' },
  },
};

describe('createCanvasNode', () => {
  it('creates a node for fdmInstance type item', () => {
    const node = createCanvasNode('canvas-01', 'node-01', fdmItem, config);
    expect(node).not.toBeNull();
    expect(defined(node).instanceType).toBe('node');
    expect(defined(node).space).toBe('instance-space');
    expect(defined(node).externalId).toBe('canvas-01_node-01');
    expect(defined(node).sources).toHaveLength(1);
    expect(defined(node).sources[0].source.externalId).toBe('FileContainer');
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props.instanceExternalId).toBe('file-001');
    expect(props.label).toBe('Pump Manual');
    expect(props.x).toBe(100);
    expect(props.y).toBe(200);
  });

  it('creates a node for CanvasAnnotation type item', () => {
    const node = createCanvasNode('canvas-01', 'node-02', annotationItem, config);
    expect(node).not.toBeNull();
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props.annotationType).toBe(TEXT_ANNOTATION_TYPE);
    expect(props.isDraggable).toBe(true);
    const nested = props.properties as Record<string, unknown>;
    expect(nested).toMatchObject({
      text: 'Note here',
      x: 10,
      y: 20,
      style: { fontSize: '36px', fill: 'rgb(0, 0, 0)' },
      zIndex: DEFAULT_TEXT_Z_INDEX,
    });
  });

  it('writes sticky notes matching Fusion instances POST shape', () => {
    const stickyItem: CanvasItem = {
      type: 'CanvasAnnotation',
      containerId: 'AnnotationContainer',
      annotationType: STICKY_NOTE_ANNOTATION_TYPE,
      properties: {
        text: 'Root cause',
        x: 100,
        y: 200,
        width: 280,
        height: 160,
      },
    };
    const node = createCanvasNode('canvas-01', 'node-sticky', stickyItem, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props).toMatchObject({
      id: 'node-sticky',
      annotationType: STICKY_NOTE_ANNOTATION_TYPE,
      containerId: null,
      isDraggable: true,
      isResizable: true,
      isSelectable: true,
    });
    expect(props.properties).toEqual({
      text: 'Root cause',
      x: 100,
      y: 200,
      width: 280,
      height: 160,
      style: { ...DEFAULT_STICKY_NOTE_STYLE },
      zIndex: DEFAULT_STICKY_NOTE_Z_INDEX,
    });
  });

  it('writes box annotations matching Fusion instances POST shape', () => {
    const boxItem: CanvasItem = {
      type: 'CanvasAnnotation',
      containerId: 'AnnotationContainer',
      annotationType: BOX_ANNOTATION_TYPE,
      properties: {
        x: 50,
        y: 100,
        width: 800,
        height: 400,
      },
    };
    const node = createCanvasNode('canvas-01', 'node-box', boxItem, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props).toMatchObject({
      id: 'node-box',
      annotationType: BOX_ANNOTATION_TYPE,
      containerId: null,
      isDraggable: true,
      isResizable: true,
      isSelectable: true,
    });
    expect(props.properties).toEqual({
      x: 50,
      y: 100,
      width: 800,
      height: 400,
      style: { ...DEFAULT_BOX_STYLE },
      zIndex: DEFAULT_BOX_Z_INDEX,
    });
  });

  it('writes polyline arrows matching Fusion instances POST shape', () => {
    const arrowItem: CanvasItem = {
      type: 'CanvasAnnotation',
      containerId: 'AnnotationContainer',
      annotationType: POLYLINE_ANNOTATION_TYPE,
      properties: {
        fromId: 'sticky-a',
        toId: 'sticky-b',
        anchorStartTo: 'right',
        anchorEndTo: 'left',
        vertices: [{ x: 0, y: 0 }],
        endEndType: 'arrow',
        style: { stroke: '#4A67FB', strokeWidth: 12 },
      },
    };
    const node = createCanvasNode('canvas-01', 'node-arrow', arrowItem, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props).toMatchObject({
      id: 'node-arrow',
      annotationType: POLYLINE_ANNOTATION_TYPE,
      containerId: null,
      isDraggable: true,
      isResizable: true,
      isSelectable: true,
    });
    expect(props.properties).toMatchObject({
      fromId: 'sticky-a',
      toId: 'sticky-b',
      anchorStartTo: 'right',
      anchorEndTo: 'left',
      endEndType: 'arrow',
      zIndex: DEFAULT_POLYLINE_Z_INDEX,
    });
  });

  it('does not apply sticky shape unless annotationType is stickyAnnotation', () => {
    const noteItem: CanvasItem = {
      type: 'CanvasAnnotation',
      containerId: 'AnnotationContainer',
      annotationType: 'note',
      properties: { text: 'Legacy' },
    };
    const node = createCanvasNode('canvas-01', 'node-legacy', noteItem, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props.annotationType).toBe('note');
    expect(props.properties).toEqual({ text: 'Legacy' });
    expect(props.containerId).toBeUndefined();
  });

  it('returns null for unknown item type', () => {
    const unknownItem = { type: 'unknown', containerId: 'Container' } as unknown as CanvasItem;
    const node = createCanvasNode('canvas-01', 'node-03', unknownItem, config);
    expect(node).toBeNull();
  });

  it('uses default dimensions when not provided', () => {
    const minimalItem: CanvasItem = {
      type: 'fdmInstance',
      containerId: 'FileContainer',
      instanceExternalId: 'f-001',
    };
    const node = createCanvasNode('c', 'n', minimalItem, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props.x).toBe(0);
    expect(props.y).toBe(0);
    expect(props.width).toBe(600);
    expect(props.height).toBe(400);
  });

  it('passes zIndex through nested properties for fdmInstance cards', () => {
    const item: CanvasItem = {
      ...fdmItem,
      properties: { zIndex: 0 },
    };
    const node = createCanvasNode('canvas-01', 'node-z', item, config);
    const props = defined(node).sources[0].properties as Record<string, unknown>;
    expect(props.properties).toEqual({ zIndex: 0 });
  });
});

describe('createCanvasEdge', () => {
  it('creates an edge linking canvas to node', () => {
    const edge = createCanvasEdge('canvas-01', 'node-01', 'canvas-01_node-01', fdmItem, config);
    expect(edge.instanceType).toBe('edge');
    expect(edge.space).toBe('instance-space');
    expect(edge.externalId).toBe('canvas-01_canvas-01_node-01');
    expect(edge.startNode.externalId).toBe('canvas-01');
    expect(edge.endNode.externalId).toBe('canvas-01_node-01');
    expect(edge.type.externalId).toBe('referencesFileContainer');
  });
});

describe('buildCanvasNodesAndEdges', () => {
  it('builds nodes and edges for valid items', () => {
    const { nodes, edges } = buildCanvasNodesAndEdges([fdmItem], 'canvas-01', config);
    expect(nodes).toHaveLength(1);
    expect(edges).toHaveLength(1);
  });

  it('skips null/falsy items', () => {
    const items = [fdmItem, null as unknown as CanvasItem, fdmItem];
    const { nodes, edges } = buildCanvasNodesAndEdges(items, 'canvas-01', config);
    expect(nodes).toHaveLength(2);
    expect(edges).toHaveLength(2);
  });

  it('skips items that produce null nodes', () => {
    const unknownItem = { type: 'unknown', containerId: 'X' } as unknown as CanvasItem;
    const { nodes, edges } = buildCanvasNodesAndEdges([unknownItem], 'c', config);
    expect(nodes).toHaveLength(0);
    expect(edges).toHaveLength(0);
  });

  it('returns empty arrays for empty input', () => {
    const { nodes, edges } = buildCanvasNodesAndEdges([], 'c', config);
    expect(nodes).toHaveLength(0);
    expect(edges).toHaveLength(0);
  });

  it('uses pre-assigned nodeInstanceId when provided on CanvasItem', () => {
    const stickyWithId: CanvasItem = {
      ...annotationItem,
      annotationType: STICKY_NOTE_ANNOTATION_TYPE,
      nodeInstanceId: 'preset-id',
      properties: { text: 'Step', x: 0, y: 0, width: 280, height: 160 },
    };
    const { nodes } = buildCanvasNodesAndEdges([stickyWithId], 'canvas-01', config);
    const props = defined(nodes[0]).sources[0].properties as Record<string, unknown>;
    expect(props.id).toBe('preset-id');
    expect(defined(nodes[0]).externalId).toBe('canvas-01_preset-id');
  });
});
