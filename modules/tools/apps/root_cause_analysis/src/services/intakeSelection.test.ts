import { describe, expect, it } from 'vitest';

import {
  buildIntakeSelectionDisplay,
  buildIntakeSelectionFromAsset,
  buildIntakeSelectionFromNotification,
  buildIntakeSelectionFromSearchResult,
} from './intakeSelection';

import type { AssetSummary } from '@/types/asset';
import type { StartingPointNotification } from '@/types/startingPoint';

describe(buildIntakeSelectionFromNotification.name, () => {
  it('maps notification fields using view intake selection config', () => {
    const notification: StartingPointNotification = {
      space: 'cdf_idm',
      externalId: 'notif-001',
      title: 'High vibration alarm',
      description: 'Compressor train alarm',
    };

    expect(buildIntakeSelectionFromNotification(notification)).toEqual({
      kind: 'notification',
      label: 'High vibration alarm',
      detail: 'notif-001',
    });
  });
});

describe(buildIntakeSelectionFromAsset.name, () => {
  it('maps asset fields using view intake selection config', () => {
    const asset: AssetSummary = {
      space: 'cdf_cdm',
      externalId: 'pump-001',
      name: 'Primary pump',
      description: 'Cooling loop pump',
    };

    expect(buildIntakeSelectionFromAsset(asset)).toEqual({
      kind: 'asset',
      label: 'Primary pump',
      detail: 'pump-001',
    });
  });

  it('uses description and external id on separate lines in full-width layout', () => {
    const asset: AssetSummary = {
      space: 'cdf_cdm',
      externalId: 'pump-001',
      name: 'Primary pump',
      description: 'Cooling loop pump',
    };

    expect(buildIntakeSelectionFromAsset(asset, { fullWidth: true })).toEqual({
      kind: 'asset',
      label: 'Primary pump',
      detail: 'Cooling loop pump',
      subDetail: 'pump-001',
    });
  });
});

describe(buildIntakeSelectionFromSearchResult.name, () => {
  it('dispatches notification search results', () => {
    const notification: StartingPointNotification = {
      space: 'cdf_idm',
      externalId: 'notif-002',
      title: 'Leak detected',
      description: '',
    };

    expect(
      buildIntakeSelectionFromSearchResult({ kind: 'notification', notification }),
    ).toEqual(buildIntakeSelectionFromNotification(notification));
  });
});

describe(buildIntakeSelectionDisplay.name, () => {
  it('formats incident number and severity into subDetail via view config', () => {
    expect(
      buildIntakeSelectionDisplay('incident', {
        externalId: 'inc-001',
        name: 'Loss of containment',
        num: 'INC-42',
        severity: 'High',
      }),
    ).toEqual({
      kind: 'incident',
      label: 'Loss of containment',
      detail: 'inc-001',
      subDetail: 'INC-42 · High',
    });
  });
});
