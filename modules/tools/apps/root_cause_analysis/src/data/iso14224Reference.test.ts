import { describe, expect, it } from 'vitest';

import {
  DETECTION_METHODS,
  SEVERITY_CLASSES,
  getEquipmentProfile,
} from './iso14224Reference';
import { defined } from '@/test/defined';

describe('SEVERITY_CLASSES', () => {
  it('is a non-empty array', () => {
    expect(Array.isArray(SEVERITY_CLASSES)).toBe(true);
    expect(SEVERITY_CLASSES.length).toBeGreaterThan(0);
  });
});

describe('DETECTION_METHODS', () => {
  it('is a non-empty array', () => {
    expect(Array.isArray(DETECTION_METHODS)).toBe(true);
    expect(DETECTION_METHODS.length).toBeGreaterThan(0);
  });
});

describe(getEquipmentProfile.name, () => {
  it('returns null for null input', () => {
    expect(getEquipmentProfile(null)).toBeNull();
  });

  it('returns null for undefined input', () => {
    expect(getEquipmentProfile(undefined)).toBeNull();
  });

  it('returns null for empty string input', () => {
    expect(getEquipmentProfile('')).toBeNull();
  });

  it('returns a profile (not null) with a classLabel for "pump"', () => {
    const profile = getEquipmentProfile('pump');
    expect(profile).not.toBeNull();
    expect(profile?.classLabel).toBeTruthy();
  });

  it('matches "PUMP" case-insensitively', () => {
    expect(getEquipmentProfile('PUMP')).not.toBeNull();
  });

  it('returns a profile for "centrifugal pump"', () => {
    expect(getEquipmentProfile('centrifugal pump')).not.toBeNull();
  });

  it('returns a profile for "compressor"', () => {
    expect(getEquipmentProfile('compressor')).not.toBeNull();
  });

  it('returns a profile for "turbine"', () => {
    expect(getEquipmentProfile('turbine')).not.toBeNull();
  });

  it('returns heat exchanger profile for "condenser"', () => {
    const profile = getEquipmentProfile('STABILIZER OVERHEAD CONDENSER');
    expect(profile?.classLabel).toBe('Heat Exchanger');
  });

  it('returns null for an unrecognised equipment type', () => {
    expect(getEquipmentProfile('unknownEquipmentXYZ')).toBeNull();
  });

  it('returned profile has classLabel, failureModes, and failureMechanisms properties', () => {
    const profile = getEquipmentProfile('pump');

    expect(profile).toMatchObject({
      classLabel: expect.any(String),
      failureModes: expect.any(Array),
      failureMechanisms: expect.any(Array),
    });
  });

  it('failureModes is an array with at least one item', () => {
    const profile = getEquipmentProfile('pump');

    expect(profile?.failureModes.length).toBeGreaterThan(0);
  });

  it('each failure mode has id (code), name, description, and severity (frequencyRange) fields', () => {
    const profile = getEquipmentProfile('pump');

    for (const mode of defined(profile).failureModes) {
      expect(mode).toMatchObject({
        code: expect.any(String),
        name: expect.any(String),
        description: expect.any(String),
        frequencyRange: expect.any(Array),
      });
    }
  });
});
