import { describe, expect, it } from 'vitest';

import {
  buildCatalogAssetCanvasItem,
  buildFdmCanvasItem,
  createCanvasCatalogIndex,
  createRcaHypothesisLabelItem,
  estimateStickyHeight,
  estimateWrappedTextHeight,
  formatRcaHypothesisLabel,
  formatRcaSummaryText,
  formatStepStickyText,
  RCA_SUMMARY_PREFIX,
  RCA_SUMMARY_TEXT_WIDTH,
  rcaSummaryTextAnnotationItem,
  resolveLayoutPlan,
  stickyNoteItem,
  wrapTextToWidth,
  viewForCatalogAsset,
} from './rcaCanvasLayoutResolver';

import {
  BOX_PADDING,
  ROW_HEADER_GAP,
  layoutRcaCanvasSlots,
} from '@/services/rcaCanvasLayoutGeometry';
import type { RcaCanvasLayoutPlan } from '@/services/rcaCanvasLayoutTypes';
import type { RcaDataCatalog } from '@/services/rcaDataCatalog';
import {
  BOX_ANNOTATION_TYPE,
  DEFAULT_FDM_CARD_Z_INDEX,
  RCA_HYPOTHESIS_LABEL_FILL,
  RCA_HYPOTHESIS_LABEL_FONT_SIZE,
  RCA_HYPOTHESIS_LABEL_Z_INDEX,
  RCA_SUMMARY_FONT_SIZE,
  RCA_SUMMARY_Z_INDEX,
  STICKY_NOTE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '@/work_package_backend/constants';


describe(estimateStickyHeight.name, () => {
  it('scales with text length within bounds', () => {
    expect(estimateStickyHeight('short')).toBe(200);
    const long = 'x'.repeat(500);
    expect(estimateStickyHeight(long)).toBeLessThanOrEqual(800);
    expect(estimateStickyHeight(long)).toBeGreaterThan(200);
  });
});

describe(stickyNoteItem.name, () => {
  it('creates a sticky note canvas annotation', () => {
    const item = stickyNoteItem('Hello');

    expect(item.type).toBe('CanvasAnnotation');
    expect(item.annotationType).toBe(STICKY_NOTE_ANNOTATION_TYPE);
    expect(item.properties?.text).toBe('Hello');
  });
});

describe(createRcaHypothesisLabelItem.name, () => {
  it('creates a green 72px text label for each hypothesis', () => {
    const item = createRcaHypothesisLabelItem(2);

    expect(item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
    expect(item.properties?.text).toBe(formatRcaHypothesisLabel(2));
    expect(item.properties?.style).toEqual({
      fontSize: RCA_HYPOTHESIS_LABEL_FONT_SIZE,
      fill: RCA_HYPOTHESIS_LABEL_FILL,
    });
    expect(item.properties?.zIndex).toBe(RCA_HYPOTHESIS_LABEL_Z_INDEX);
  });
});

describe(formatStepStickyText.name, () => {
  it('labels each why with its step number', () => {
    expect(formatStepStickyText(1, 'What failed?', 'Seal')).toBe(
      'Why 1: What failed?\nA: Seal',
    );
    expect(formatStepStickyText(3, 'Next why?', 'Root cause')).toBe(
      'Why 3: Next why?\nA: Root cause',
    );
  });
});

describe(formatRcaSummaryText.name, () => {
  it('prefixes the RCA summary and appends root cause statement', () => {
    expect(formatRcaSummaryText('Seal leak', 'Failed gasket')).toBe(
      `${RCA_SUMMARY_PREFIX}Seal leak\n\nFailed gasket`,
    );
    expect(formatRcaSummaryText('', 'Failed gasket')).toBe(
      `${RCA_SUMMARY_PREFIX}Failed gasket`,
    );
  });
});

describe(wrapTextToWidth.name, () => {
  it('wraps long text to estimated line width at 32px', () => {
    const long = 'word '.repeat(40).trim();
    const wrapped = wrapTextToWidth(long, RCA_SUMMARY_TEXT_WIDTH, RCA_SUMMARY_FONT_SIZE);
    const lines = wrapped.split('\n');

    expect(lines.length).toBeGreaterThan(1);
    expect(estimateWrappedTextHeight(wrapped, RCA_SUMMARY_TEXT_WIDTH)).toBeGreaterThan(
      40,
    );
  });
});

describe(rcaSummaryTextAnnotationItem.name, () => {
  it('creates a 32px text annotation with wrapped summary text', () => {
    const item = rcaSummaryTextAnnotationItem('Seal failure', 'Gasket leak');

    expect(item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
    expect(item.properties?.text).toContain(RCA_SUMMARY_PREFIX);
    expect(item.properties?.text).toContain('Seal failure');
    expect(item.properties?.text).toContain('Gasket leak');
    expect(item.properties?.style).toMatchObject({
      fontSize: RCA_SUMMARY_FONT_SIZE,
    });
    expect(item.properties?.zIndex).toBe(RCA_SUMMARY_Z_INDEX);
    expect(RCA_SUMMARY_FONT_SIZE).toBe('32px');
  });
});

describe(createCanvasCatalogIndex.name, () => {
  it('indexes catalog resources by key', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);

    expect(index.assets.has('sp:plant')).toBe(true);
    expect(index.timeSeries.has('sp:ts-1')).toBe(true);
    expect(index.files.has('sp:doc-1')).toBe(true);
    expect(index.workOrders.get('sp:wo-1')).toEqual({
      space: 'sp',
      externalId: 'wo-1',
    });
  });
});

describe(viewForCatalogAsset.name, () => {
  it('resolves equipment and primary asset views', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);

    const primaryView = viewForCatalogAsset('sp', 'plant', catalog, index);
    const equipmentView = viewForCatalogAsset('sp', 'eq-1', catalog, index);

    expect(primaryView.externalId).toBe('CogniteAsset');
    expect(equipmentView.externalId).toBe('CogniteAsset');
  });
});

describe(buildFdmCanvasItem.name, () => {
  it('builds a time series item when present in catalog', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);
    const warnings: string[] = [];

    const item = buildFdmCanvasItem(
      {
        resourceType: 'timeseries',
        space: 'sp',
        externalId: 'ts-1',
        label: 'Flow',
      },
      catalog,
      index,
      warnings,
    );

    expect(item?.type).toBe('fdmInstance');
    expect(item?.instanceExternalId).toBe('ts-1');
    expect(item?.properties).toEqual({ zIndex: DEFAULT_FDM_CARD_Z_INDEX });
    expect(warnings).toEqual([]);
  });

  it('drops refs missing from catalog and records warnings', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);
    const warnings: string[] = [];

    const item = buildFdmCanvasItem(
      {
        resourceType: 'file',
        space: 'sp',
        externalId: 'missing-file',
      },
      catalog,
      index,
      warnings,
    );

    expect(item).toBeNull();
    expect(warnings[0]).toContain('Dropped file');
  });
});

describe(buildCatalogAssetCanvasItem.name, () => {
  it('builds an asset card for catalog assets', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);

    const item = buildCatalogAssetCanvasItem(
      'sp',
      'eq-1',
      catalog,
      index,
      'Pump',
    );

    expect(item.type).toBe('fdmInstance');
    expect(item.instanceExternalId).toBe('eq-1');
    expect(item.label).toBe('Pump');
    expect(item.properties).toEqual({ zIndex: DEFAULT_FDM_CARD_Z_INDEX });
  });
});

describe(resolveLayoutPlan.name, () => {
  it('produces sticky and data slots for RCA steps', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA 1',
          rootCauseStatement: 'Seal failure',
          stickyNote: { text: 'RCA group 1' },
          steps: [
            {
              stepNumber: 1,
              question: 'What failed?',
              answer: 'Mechanical seal',
              fdmRefs: [
                {
                  resourceType: 'timeseries',
                  space: 'sp',
                  externalId: 'ts-1',
                },
              ],
              textOnlyEvidence: ['Operator report'],
            },
          ],
        },
      ],
    };

    const { slots, warnings } = resolveLayoutPlan(plan, catalog);

    expect(warnings).toEqual([]);
    expect(
      slots.some(
        (slot) =>
          slot.kind === 'rcaHypothesisLabel' &&
          slot.item.properties?.text === 'RCA Hypothesis 1',
      ),
    ).toBe(true);
    expect(slots.some((s) => s.kind === 'rcaHeader')).toBe(true);
    expect(slots.some((s) => s.kind === 'stepSticky')).toBe(true);
    const dataItems = slots
      .filter((s) => s.kind === 'stepData' && s.item.type === 'fdmInstance')
      .map((s) => s.item.instanceExternalId);
    expect(dataItems).toEqual(['ts-1']);
  });

  it('creates an RCA summary header from rootCauseStatement when stickyNote is absent', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA 1',
          rootCauseStatement: 'Seal failure caused the leak',
          steps: [
            {
              stepNumber: 1,
              question: 'What failed?',
              answer: 'Mechanical seal',
              fdmRefs: [],
            },
          ],
        },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    const header = slots.find((slot) => slot.kind === 'rcaHeader');

    expect(header?.item.annotationType).toBe(TEXT_ANNOTATION_TYPE);
    expect(header?.item.properties?.text).toContain(
      `${RCA_SUMMARY_PREFIX}Seal failure caused`,
    );
    expect(header?.item.properties?.text).toContain('the leak');
  });

  it('builds work order items with suffix catalog matching', () => {
    const catalog = sampleCatalog();
    const index = createCanvasCatalogIndex(catalog);
    const warnings: string[] = [];

    const item = buildFdmCanvasItem(
      { resourceType: 'workorder', space: 'sp', externalId: 'wo-1' },
      catalog,
      index,
      warnings,
    );

    expect(item?.instanceExternalId).toBe('wo-1');
    expect(warnings).toEqual([]);
  });

  it('builds file and incident items from catalog', () => {
    const catalog = {
      ...sampleCatalog(),
      incidents: [{ space: 'sp', externalId: 'inc-1', name: 'Leak' }],
    };
    const index = createCanvasCatalogIndex(catalog);
    const warnings: string[] = [];

    const file = buildFdmCanvasItem(
      { resourceType: 'file', space: 'sp', externalId: 'doc-1', label: 'Manual' },
      catalog,
      index,
      warnings,
    );
    const incident = buildFdmCanvasItem(
      { resourceType: 'incident', space: 'sp', externalId: 'inc-1' },
      catalog,
      index,
      warnings,
    );

    expect(file?.label).toBe('Manual');
    expect(incident?.instanceExternalId).toBe('inc-1');
    expect(warnings).toEqual([]);
  });

  it('builds LIMS sample point and result items', () => {
    const catalog = {
      ...sampleCatalog(),
      limsSamplePoints: [{ space: 'sp', externalId: 'sp-1', name: 'Inlet' }],
      limsResults: [{ space: 'sp', externalId: 'r-1', name: 'pH' }],
    };
    const index = createCanvasCatalogIndex(catalog);
    const warnings: string[] = [];

    const samplePoint = buildFdmCanvasItem(
      { resourceType: 'limssamplepoint', space: 'sp', externalId: 'sp-1' },
      catalog,
      index,
      warnings,
    );
    const result = buildFdmCanvasItem(
      { resourceType: 'limsresult', space: 'sp', externalId: 'r-1' },
      catalog,
      index,
      warnings,
    );

    expect(samplePoint?.instanceExternalId).toBe('sp-1');
    expect(result?.instanceExternalId).toBe('r-1');
    expect(warnings).toEqual([]);
  });

  it('numbers hypothesis labels top to bottom across multiple RCA rows', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 2,
          title: 'RCA 2',
          steps: [
            {
              stepNumber: 1,
              question: 'Why?',
              answer: 'Because',
              fdmRefs: [],
            },
          ],
        },
        {
          groupNumber: 1,
          title: 'RCA 1',
          steps: [
            {
              stepNumber: 1,
              question: 'Why?',
              answer: 'Because',
              fdmRefs: [],
            },
          ],
        },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    const labels = slots
      .filter((slot) => slot.kind === 'rcaHypothesisLabel')
      .sort((a, b) => a.rowIndex - b.rowIndex)
      .map((slot) => slot.item.properties?.text);

    expect(labels).toEqual(['RCA Hypothesis 1', 'RCA Hypothesis 2']);
  });

  it('places hypothesis labels above each RCA row in layout', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA 1',
          stickyNote: { text: 'Summary' },
          steps: [
            {
              stepNumber: 1,
              question: 'Why?',
              answer: 'Because',
              fdmRefs: [],
            },
          ],
        },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    const placed = layoutRcaCanvasSlots(slots);
    const label = placed.find(
      (item) =>
        item.annotationType === TEXT_ANNOTATION_TYPE &&
        item.properties?.text === 'RCA Hypothesis 1',
    );

    expect(label?.properties).toMatchObject({ x: 0, y: 0 });
    expect(
      placed.some(
        (item) =>
          item.annotationType === TEXT_ANNOTATION_TYPE &&
          typeof item.properties?.text === 'string' &&
          item.properties.text.startsWith(RCA_SUMMARY_PREFIX) &&
          item.properties.text.includes('Summary') &&
          typeof item.properties?.y === 'number' &&
          (item.properties.y as number) > 0,
      ),
    ).toBe(true);
  });

  it('boxes each hypothesis row content with the green label outside', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA 1',
          stickyNote: { text: 'Summary' },
          steps: [
            {
              stepNumber: 1,
              question: 'Why?',
              answer: 'Because',
              fdmRefs: [
                {
                  resourceType: 'file',
                  space: 'sp',
                  externalId: 'doc-1',
                },
              ],
            },
          ],
        },
        {
          groupNumber: 2,
          title: 'RCA 2',
          stickyNote: { text: 'Other' },
          steps: [
            {
              stepNumber: 1,
              question: 'Why 2?',
              answer: 'Because 2',
              fdmRefs: [],
            },
          ],
        },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    const placed = layoutRcaCanvasSlots(slots);

    const boxes = placed.filter(
      (item) => item.annotationType === BOX_ANNOTATION_TYPE,
    );
    expect(boxes).toHaveLength(2);

    const label1 = placed.find(
      (item) =>
        item.annotationType === TEXT_ANNOTATION_TYPE &&
        item.properties?.text === 'RCA Hypothesis 1',
    );
    const header1 = placed.find(
      (item) =>
        item.annotationType === TEXT_ANNOTATION_TYPE &&
        typeof item.properties?.text === 'string' &&
        item.properties.text.startsWith(RCA_SUMMARY_PREFIX) &&
        item.properties.text.includes('Summary'),
    );
    const evidence1 = placed.find((item) => item.instanceExternalId === 'doc-1');
    const step1 = placed.find(
      (item) =>
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE &&
        typeof item.properties?.text === 'string' &&
        item.properties.text.startsWith('Why 1:'),
    );

    const box1 = boxes[0];
    const box1X = box1.properties?.x as number;
    const box1Y = box1.properties?.y as number;
    const box1W = box1.properties?.width as number;
    const box1H = box1.properties?.height as number;

    expect(label1?.properties?.y).toBeTypeOf('number');
    expect(label1?.properties?.y as number).toBeLessThan(box1Y);

    expect(header1?.properties?.x).toBe(box1X + BOX_PADDING);
    expect(header1?.properties?.y).toBe(box1Y + BOX_PADDING);

    const step1Y = step1?.properties?.y as number;
    const headerBottom =
      (header1?.properties?.y as number) +
      estimateWrappedTextHeight(
        String(header1?.properties?.text ?? ''),
        RCA_SUMMARY_TEXT_WIDTH,
      );
    expect(step1Y).toBeGreaterThanOrEqual(headerBottom + ROW_HEADER_GAP - 1);

    for (const content of [header1, step1, evidence1]) {
      expect(content).toBeDefined();
      const x =
        content?.type === 'fdmInstance'
          ? (content.x as number)
          : (content?.properties?.x as number);
      const y =
        content?.type === 'fdmInstance'
          ? (content.y as number)
          : (content?.properties?.y as number);
      const w =
        content?.type === 'fdmInstance'
          ? (content.width as number)
          : content?.annotationType === TEXT_ANNOTATION_TYPE
            ? RCA_SUMMARY_TEXT_WIDTH
            : (content?.properties?.width as number);
      const h =
        content?.type === 'fdmInstance'
          ? (content.height as number)
          : content?.annotationType === TEXT_ANNOTATION_TYPE
            ? estimateWrappedTextHeight(
                String(content?.properties?.text ?? ''),
                RCA_SUMMARY_TEXT_WIDTH,
              )
            : (content?.properties?.height as number);

      expect(x).toBeGreaterThanOrEqual(box1X);
      expect(y).toBeGreaterThanOrEqual(box1Y);
      expect(x + w).toBeLessThanOrEqual(box1X + box1W);
      expect(y + h).toBeLessThanOrEqual(box1Y + box1H);
    }
  });

  it('places missing-data sticky under left evidence, not below work-order stack', () => {
    const catalog = sampleCatalog();
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA 1',
          steps: [
            {
              stepNumber: 1,
              question: 'Why?',
              answer: 'Because',
              fdmRefs: [
                {
                  resourceType: 'file',
                  space: 'sp',
                  externalId: 'doc-1',
                },
                {
                  resourceType: 'workorder',
                  space: 'sp',
                  externalId: 'wo-1',
                },
              ],
              missingData: ['Leak rate'],
            },
          ],
        },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    expect(slots.some((slot) => slot.kind === 'stepMissingData')).toBe(true);

    const fileSlot = slots.find(
      (slot) =>
        slot.kind === 'stepData' && slot.item.instanceExternalId === 'doc-1',
    );
    const woSlot = slots.find(
      (slot) =>
        slot.kind === 'stepData' && slot.item.instanceExternalId === 'wo-1',
    );
    expect(fileSlot?.dataColumn).toBe(0);
    expect(woSlot?.dataColumn).toBe(1);

    const placed = layoutRcaCanvasSlots(slots);
    const file = placed.find((item) => item.instanceExternalId === 'doc-1');
    const missing = placed.find(
      (item) =>
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE &&
        typeof item.properties?.text === 'string' &&
        item.properties.text.startsWith('Missing data:'),
    );
    const workOrder = placed.find((item) => item.instanceExternalId === 'wo-1');

    expect(file?.y).toBeTypeOf('number');
    expect(missing?.properties?.y).toBeTypeOf('number');
    expect(workOrder?.y).toBeTypeOf('number');

    const fileBottom = (file?.y ?? 0) + (file?.height ?? 0);
    const missingY = missing?.properties?.y as number;
    expect(missingY).toBeGreaterThan(fileBottom);
    expect(missingY - fileBottom).toBeLessThanOrEqual(50);
    expect(workOrder?.y).toBe(file?.y);
  });

  it('pins missing-data at dataStartY when only work orders occupy the right column', () => {
    const plan: RcaCanvasLayoutPlan = {
      rcas: [
        {
          groupNumber: 1,
          title: 'RCA',
          stickyNote: { text: 'summary' },
          steps: [
            {
              stepNumber: 1,
              question: 'q1',
              answer: 'a1',
              fdmRefs: [
                {
                  resourceType: 'workorder',
                  space: 'sp',
                  externalId: 'wo-1',
                  label: 'WO-1',
                },
                {
                  resourceType: 'workorder',
                  space: 'sp',
                  externalId: 'wo-2',
                  label: 'WO-2',
                },
                {
                  resourceType: 'workorder',
                  space: 'sp',
                  externalId: 'wo-3',
                  label: 'WO-3',
                },
              ],
              missingData: ['close-out', 'as-found', 'function test'],
            },
          ],
        },
      ],
    };

    const catalog = {
      ...sampleCatalog(),
      workOrders: [
        { space: 'sp', externalId: 'wo-1' },
        { space: 'sp', externalId: 'wo-2' },
        { space: 'sp', externalId: 'wo-3' },
      ],
    };

    const { slots } = resolveLayoutPlan(plan, catalog);
    const placed = layoutRcaCanvasSlots(slots);

    const sticky = placed.find(
      (item) =>
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE &&
        typeof item.properties?.text === 'string' &&
        item.properties.text.startsWith('Why 1:'),
    );
    const missing = placed.find(
      (item) =>
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE &&
        typeof item.properties?.text === 'string' &&
        item.properties.text.startsWith('Missing data:'),
    );
    const workOrders = placed.filter((item) =>
      ['wo-1', 'wo-2', 'wo-3'].includes(item.instanceExternalId ?? ''),
    );

    expect(workOrders).toHaveLength(3);
    expect(missing?.properties?.y).toBeTypeOf('number');
    expect(sticky?.properties?.y).toBeTypeOf('number');

    const stickyBottom =
      (sticky?.properties?.y as number) + (sticky?.properties?.height as number);
    const missingY = missing?.properties?.y as number;
    const tallestWoBottom = Math.max(
      ...workOrders.map((item) => (item.y ?? 0) + (item.height ?? 0)),
    );

    // Missing data sits just under the step sticky / data start — not under the WO stack.
    expect(missingY).toBeGreaterThan(stickyBottom);
    expect(missingY - stickyBottom).toBeLessThanOrEqual(80);
    expect(missingY).toBeLessThan(tallestWoBottom - 100);
  });
});

function sampleCatalog(): RcaDataCatalog {
  return {
    primaryAsset: { space: 'sp', externalId: 'plant', name: 'Plant' },
    assetsAndEquipment: [
      {
        space: 'sp',
        externalId: 'eq-1',
        type: 'equipment',
        name: 'Pump',
      },
    ],
    equipmentTagLinks: [],
    timeSeries: [{ space: 'sp', externalId: 'ts-1', name: 'Flow' }],
    files: [{ space: 'sp', externalId: 'doc-1', name: 'Manual' }],
    workOrders: [{ space: 'sp', externalId: 'wo-1' }],
    notifications: [],
    incidents: [],
    limsSamplePoints: [],
    limsResults: [],
  };
}
