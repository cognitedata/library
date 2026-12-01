import { describe, expect, it } from 'vitest';

import { HYPOTHESIS_LABEL_GAP, STEP_DATA_GAP } from './rcaCanvasLayoutGeometry';
import {
  STICKY_WIDTH,
  estimateStickyHeight,
  textAnnotationLayoutHeight,
} from './rcaCanvasLayoutResolver';
import { buildStartingPointSection } from './rcaCanvasStartingPointSection';

import {
  DEFAULT_FDM_CARD_Z_INDEX,
  NOTIFICATION_FDM_Z_INDEX,
  NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
  STICKY_NOTE_ANNOTATION_TYPE,
  TEXT_ANNOTATION_TYPE,
} from '@/canvas-builder/constants';
import {
  CARD_HEIGHT,
  CARD_WIDTH,
  NOTIFICATION_CARD_HEIGHT,
} from '@/canvas-builder/services/canvas-layout';
import type { RcaDataCatalog } from '@/services/rcaDataCatalog';
import { defined } from '@/test/defined';

const catalog: RcaDataCatalog = {
  primaryAsset: { space: 'asset-sp', externalId: 'PRIMARY', name: 'Feed Pump' },
  assetsAndEquipment: [
    { space: 'asset-sp', externalId: 'PRIMARY', type: 'asset', name: 'Feed Pump' },
  ],
  equipmentTagLinks: [],
  timeSeries: [],
  files: [],
  workOrders: [],
  notifications: [],
  incidents: [],
  limsSamplePoints: [],
  limsResults: [],
};

describe(buildStartingPointSection.name, () => {
  it('places the primary asset below an Incident Summary title when no problem description or notification is present', () => {
    const startY = 0;
    const { items, sectionHeight } = buildStartingPointSection(catalog, {}, startY);

    const header = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === TEXT_ANNOTATION_TYPE,
    );
    expect(header).toBeDefined();
    expect(header?.properties).toMatchObject({
      text: 'Incident Summary',
      x: 0,
      y: startY,
      zIndex: NOTIFICATION_TIMELINE_TITLE_Z_INDEX,
    });

    const titleHeight = textAnnotationLayoutHeight(defined(header));
    const cards = items.filter((item) => item.type === 'fdmInstance');
    expect(cards).toHaveLength(1);
    expect(cards[0]?.instanceExternalId).toBe('PRIMARY');
    expect(cards[0]?.x).toBe(0);
    expect(cards[0]?.y).toBe(startY + titleHeight + HYPOTHESIS_LABEL_GAP);
    expect(cards[0]?.height).toBe(CARD_HEIGHT);
    expect(cards[0]?.properties).toEqual({ zIndex: DEFAULT_FDM_CARD_Z_INDEX });
    expect(sectionHeight).toBe(titleHeight + HYPOTHESIS_LABEL_GAP + CARD_HEIGHT);
  });

  it('places the problem statement first, followed by the notification and asset to the right', () => {
    const problemDescription = 'High vibration on bearing';
    const stickyText = `Problem Statement:\n${problemDescription}`;
    const { items, sectionHeight } = buildStartingPointSection(
      catalog,
      {
        problemDescription,
        notification: {
          space: 'notif-sp',
          externalId: 'notif-1',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        },
      },
      0,
    );

    const header = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === TEXT_ANNOTATION_TYPE,
    );
    const titleHeight = textAnnotationLayoutHeight(defined(header));

    const sticky = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE,
    );
    expect(sticky?.properties).toMatchObject({
      text: stickyText,
      width: STICKY_WIDTH,
      height: estimateStickyHeight(stickyText),
      x: 0,
      y: titleHeight + HYPOTHESIS_LABEL_GAP,
    });

    const cards = items.filter((item) => item.type === 'fdmInstance');
    expect(cards).toHaveLength(2);
    expect(cards[0]?.instanceExternalId).toBe('notif-1');
    expect(cards[0]?.instanceSpace).toBe('notif-sp');
    expect(cards[0]?.label).toBe('Vibration alarm');
    expect(cards[0]?.x).toBe(STICKY_WIDTH + STEP_DATA_GAP);
    expect(cards[0]?.y).toBe(titleHeight + HYPOTHESIS_LABEL_GAP);
    expect(cards[0]?.height).toBe(NOTIFICATION_CARD_HEIGHT);
    expect(cards[0]?.properties).toEqual({ zIndex: NOTIFICATION_FDM_Z_INDEX });

    expect(cards[1]?.instanceExternalId).toBe('PRIMARY');
    expect(cards[1]?.x).toBe(
      STICKY_WIDTH + STEP_DATA_GAP + CARD_WIDTH + STEP_DATA_GAP,
    );
    expect(cards[1]?.y).toBe(titleHeight + HYPOTHESIS_LABEL_GAP);

    const expectedRowHeight = Math.max(
      CARD_HEIGHT,
      NOTIFICATION_CARD_HEIGHT,
      estimateStickyHeight(stickyText),
    );
    expect(sectionHeight).toBe(titleHeight + HYPOTHESIS_LABEL_GAP + expectedRowHeight);
  });

  it('places the problem statement first and asset to the right when there is no notification', () => {
    const problemDescription = 'High vibration on bearing';
    const stickyText = `Problem Statement:\n${problemDescription}`;
    const { items } = buildStartingPointSection(
      catalog,
      { problemDescription },
      0,
    );

    const header = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === TEXT_ANNOTATION_TYPE,
    );
    const titleHeight = textAnnotationLayoutHeight(defined(header));

    const sticky = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === STICKY_NOTE_ANNOTATION_TYPE,
    );
    expect(sticky?.properties).toMatchObject({
      text: stickyText,
      x: 0,
      y: titleHeight + HYPOTHESIS_LABEL_GAP,
    });

    const cards = items.filter((item) => item.type === 'fdmInstance');
    expect(cards).toHaveLength(1);
    expect(cards[0]?.instanceExternalId).toBe('PRIMARY');
    expect(cards[0]?.x).toBe(STICKY_WIDTH + STEP_DATA_GAP);
    expect(cards[0]?.y).toBe(titleHeight + HYPOTHESIS_LABEL_GAP);
  });

  it('places notification first and asset to the right when problem description is omitted', () => {
    const { items, sectionHeight } = buildStartingPointSection(
      catalog,
      {
        problemDescription: '   ',
        notification: {
          space: 'notif-sp',
          externalId: 'notif-1',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        },
      },
      0,
    );

    const header = items.find(
      (item) =>
        item.type === 'CanvasAnnotation' &&
        item.annotationType === TEXT_ANNOTATION_TYPE,
    );
    const titleHeight = textAnnotationLayoutHeight(defined(header));

    expect(
      items.some(
        (item) =>
          item.type === 'CanvasAnnotation' &&
          item.annotationType === STICKY_NOTE_ANNOTATION_TYPE,
      ),
    ).toBe(false);

    const cards = items.filter((item) => item.type === 'fdmInstance');
    expect(cards).toHaveLength(2);
    expect(cards[0]?.instanceExternalId).toBe('notif-1');
    expect(cards[0]?.x).toBe(0);
    expect(cards[0]?.y).toBe(titleHeight + HYPOTHESIS_LABEL_GAP);
    expect(cards[1]?.instanceExternalId).toBe('PRIMARY');
    expect(cards[1]?.x).toBe(CARD_WIDTH + STEP_DATA_GAP);
    expect(cards[1]?.y).toBe(titleHeight + HYPOTHESIS_LABEL_GAP);
    expect(sectionHeight).toBe(titleHeight + HYPOTHESIS_LABEL_GAP + NOTIFICATION_CARD_HEIGHT);
  });
});
