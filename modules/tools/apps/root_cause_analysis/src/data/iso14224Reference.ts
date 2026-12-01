/**
 * ISO 14224:2016 reference data — per equipment class.
 *
 * Each equipment class (Pump, Compressor, Gas Turbine, Heat Exchanger) has its
 * own failure mode distribution, failure mechanisms, and taxonomy metadata
 * sourced from the relevant ISO 14224 table.
 *
 * The page renders whichever class-specific dataset matches the asset's
 * isoClass string, falling back to a generic "rotating equipment" profile.
 */

// ─── Shared Interfaces ──────────────────────────────────────────

export interface ISOFailureMode {
  code: string;
  abbreviation: string;
  name: string;
  description: string;
  /** Approximate share of total failures (%) */
  frequencyRange: [number, number];
}

interface ISOSeverityClass {
  code: string;
  label: string;
  description: string;
  examples: string[];
}

interface ISODetectionMethod {
  code: string;
  method: string;
  description: string;
}

export interface ISOFailureMechanism {
  code: string;
  abbreviation: string;
  name: string;
  applicableModes: string[];
}

export interface ISOEquipmentProfile {
  classLabel: string;
  taxonomyLevel: string;
  isoTableRef: string;
  failureModes: ISOFailureMode[];
  failureMechanisms: ISOFailureMechanism[];
}

// ─── Severity Classes (shared across all classes per ISO 14224 §9) ──

export const SEVERITY_CLASSES: ISOSeverityClass[] = [
  {
    code: 'CR',
    label: 'Critical',
    description:
      'Complete loss of equipment ability to perform its required function.',
    examples: [
      'Equipment seized',
      'Catastrophic seal failure',
      'Shaft fracture',
    ],
  },
  {
    code: 'DG',
    label: 'Degraded',
    description:
      'Equipment can still perform but outside acceptable limits or with reduced performance.',
    examples: ['Reduced output', 'Excessive vibration', 'Minor seal leak'],
  },
  {
    code: 'IN',
    label: 'Incipient',
    description:
      'Fault detected that has not yet resulted in functional deviation, but will progress if unaddressed.',
    examples: [
      'Early-stage bearing wear via vibration analysis',
      'Minor pitting on seal faces',
    ],
  },
];

// ─── Detection Methods (shared across all classes per ISO 14224 §7) ──

export const DETECTION_METHODS: ISODetectionMethod[] = [
  {
    code: 'DM-02',
    method: 'Continuous Monitoring',
    description:
      'Online condition monitoring (vibration, temperature, pressure)',
  },
  {
    code: 'DM-01',
    method: 'Periodic Maintenance',
    description: 'Found during scheduled PM / inspection',
  },
  {
    code: 'DM-06',
    method: 'Predictive Maintenance',
    description: 'PdM techniques (oil analysis, thermography, ultrasound)',
  },
  {
    code: 'DM-04',
    method: 'Operator Observation',
    description: 'Noticed by operator during rounds (visual, audible, smell)',
  },
  {
    code: 'DM-05',
    method: 'Process Deviation',
    description: 'Detected via process parameter alarm (flow, pressure, level)',
  },
  {
    code: 'DM-03',
    method: 'Functional Testing',
    description: 'Detected during functional test / start-up',
  },
  {
    code: 'DM-07',
    method: 'Overhaul / Turnaround',
    description: 'Found during planned overhaul or shutdown',
  },
];

// ─── Pump – Centrifugal  (ISO 14224, Table B.6) ─────────────────

const PUMP_PROFILE: ISOEquipmentProfile = {
  classLabel: 'Pump – Centrifugal',
  taxonomyLevel:
    'Taxonomy Level 6 — Equipment Unit. Rotating Equipment per ISO 14224:2016, Table B.6.',
  isoTableRef: 'ISO 14224:2016 Table B.6',
  failureModes: [
    {
      code: 'FM-06',
      abbreviation: 'ELP',
      name: 'External Leakage — Process',
      description:
        'Leakage of process fluid through the pump boundary (seals, gaskets, flanges).',
      frequencyRange: [25, 35],
    },
    {
      code: 'FM-09',
      abbreviation: 'VIB',
      name: 'Abnormal Vibration',
      description:
        'Vibration exceeds acceptable limits or shows abnormal frequency patterns.',
      frequencyRange: [12, 18],
    },
    {
      code: 'FM-04',
      abbreviation: 'LOW',
      name: 'Low Output',
      description:
        'Reduced flow, pressure, or both below minimum acceptable level.',
      frequencyRange: [10, 15],
    },
    {
      code: 'FM-02',
      abbreviation: 'FTR',
      name: 'Failure to Run',
      description:
        'Pump stops or ceases to deliver required function during normal operation.',
      frequencyRange: [8, 12],
    },
    {
      code: 'FM-11',
      abbreviation: 'OHE',
      name: 'Overheating',
      description:
        'Component temperatures exceed acceptable limits (bearings, seals, casing).',
      frequencyRange: [5, 10],
    },
    {
      code: 'FM-01',
      abbreviation: 'FTS',
      name: 'Failure to Start',
      description:
        'Pump fails to start or reach minimum functional performance on demand.',
      frequencyRange: [5, 8],
    },
    {
      code: 'FM-03',
      abbreviation: 'STP',
      name: 'Spurious Trip',
      description:
        'Pump trips or stops without a valid process or safety reason.',
      frequencyRange: [4, 7],
    },
  ],
  failureMechanisms: [
    {
      code: 'MC-01',
      abbreviation: 'WEA',
      name: 'Wear',
      applicableModes: ['FM-04', 'FM-06', 'FM-08', 'FM-09'],
    },
    {
      code: 'MC-12',
      abbreviation: 'SDF',
      name: 'Seal Degradation / Failure',
      applicableModes: ['FM-06', 'FM-07', 'FM-08'],
    },
    {
      code: 'MC-11',
      abbreviation: 'BDA',
      name: 'Bearing Damage / Failure',
      applicableModes: ['FM-02', 'FM-09', 'FM-10', 'FM-11'],
    },
    {
      code: 'MC-08',
      abbreviation: 'CAV',
      name: 'Cavitation',
      applicableModes: ['FM-04', 'FM-09', 'FM-10', 'FM-15'],
    },
    {
      code: 'MC-14',
      abbreviation: 'MAL',
      name: 'Misalignment',
      applicableModes: ['FM-02', 'FM-09', 'FM-10', 'FM-11'],
    },
    {
      code: 'MC-04',
      abbreviation: 'FAT',
      name: 'Fatigue',
      applicableModes: ['FM-02', 'FM-06', 'FM-09', 'FM-17'],
    },
  ],
};

// ─── Compressor – Centrifugal  (ISO 14224, Table B.5) ────────────

const COMPRESSOR_PROFILE: ISOEquipmentProfile = {
  classLabel: 'Compressor – Centrifugal',
  taxonomyLevel:
    'Taxonomy Level 6 — Equipment Unit. Rotating Equipment per ISO 14224:2016, Table B.5.',
  isoTableRef: 'ISO 14224:2016 Table B.5',
  failureModes: [
    {
      code: 'FM-09',
      abbreviation: 'VIB',
      name: 'Abnormal Vibration',
      description:
        'Vibration exceeds acceptable limits; common dominant mode for centrifugal compressors.',
      frequencyRange: [20, 30],
    },
    {
      code: 'FM-11',
      abbreviation: 'OHE',
      name: 'High Discharge / Bearing Temperature',
      description:
        'Discharge, bearing, or seal temperatures exceed acceptable limits.',
      frequencyRange: [12, 18],
    },
    {
      code: 'FM-06',
      abbreviation: 'ELP',
      name: 'External Leakage — Process Gas',
      description:
        'Process gas leakage through dry gas seals, casing joints, or flange connections.',
      frequencyRange: [10, 16],
    },
    {
      code: 'FM-02',
      abbreviation: 'FTR',
      name: 'Failure to Run',
      description:
        'Compressor trips or stops delivering function during continuous operation.',
      frequencyRange: [8, 14],
    },
    {
      code: 'FM-04',
      abbreviation: 'LOW',
      name: 'Low Output / Surge',
      description:
        'Reduced flow or head; operating near surge line with unstable performance.',
      frequencyRange: [6, 10],
    },
    {
      code: 'FM-03',
      abbreviation: 'STP',
      name: 'Spurious Trip',
      description:
        'Compressor trips without valid process or safety cause (instrument or control fault).',
      frequencyRange: [5, 9],
    },
    {
      code: 'FM-01',
      abbreviation: 'FTS',
      name: 'Failure to Start',
      description:
        'Compressor fails to start on demand or cannot achieve minimum stable speed.',
      frequencyRange: [3, 6],
    },
  ],
  failureMechanisms: [
    {
      code: 'MC-11',
      abbreviation: 'BDA',
      name: 'Bearing Damage / Failure',
      applicableModes: ['FM-02', 'FM-09', 'FM-10', 'FM-11'],
    },
    {
      code: 'MC-17',
      abbreviation: 'LUB',
      name: 'Lubrication Failure',
      applicableModes: ['FM-02', 'FM-09', 'FM-11'],
    },
    {
      code: 'MC-15',
      abbreviation: 'IMB',
      name: 'Rotor Imbalance',
      applicableModes: ['FM-09', 'FM-10'],
    },
    {
      code: 'MC-14',
      abbreviation: 'MAL',
      name: 'Misalignment',
      applicableModes: ['FM-02', 'FM-09', 'FM-10', 'FM-11'],
    },
    {
      code: 'MC-12',
      abbreviation: 'SDF',
      name: 'Seal Degradation / Failure',
      applicableModes: ['FM-06', 'FM-07', 'FM-08'],
    },
    {
      code: 'MC-13',
      abbreviation: 'FOU',
      name: 'Fouling / Contamination',
      applicableModes: ['FM-04', 'FM-11', 'FM-16'],
    },
    {
      code: 'MC-04',
      abbreviation: 'FAT',
      name: 'Fatigue',
      applicableModes: ['FM-02', 'FM-06', 'FM-09', 'FM-17'],
    },
  ],
};

// ─── Turbine – Gas  (ISO 14224, Table B.3) ───────────────────────

const TURBINE_PROFILE: ISOEquipmentProfile = {
  classLabel: 'Turbine – Gas',
  taxonomyLevel:
    'Taxonomy Level 6 — Equipment Unit. Prime Mover per ISO 14224:2016, Table B.3.',
  isoTableRef: 'ISO 14224:2016 Table B.3',
  failureModes: [
    {
      code: 'FM-11',
      abbreviation: 'OHE',
      name: 'High Exhaust Temperature',
      description:
        'Exhaust gas or component temperatures exceed operational limits, indicating hot gas path degradation or combustion issues.',
      frequencyRange: [18, 25],
    },
    {
      code: 'FM-09',
      abbreviation: 'VIB',
      name: 'Abnormal Vibration',
      description:
        'Rotor, bearing, or casing vibration exceeds acceptable limits or shows abnormal frequency patterns.',
      frequencyRange: [12, 18],
    },
    {
      code: 'FM-01',
      abbreviation: 'FTS',
      name: 'Failure to Start',
      description:
        'Turbine fails to ignite, reach idle speed, or complete start-up sequence.',
      frequencyRange: [10, 15],
    },
    {
      code: 'FM-04',
      abbreviation: 'LOW',
      name: 'Low Output / Power Degradation',
      description:
        'Reduced power output or efficiency below minimum acceptable level due to fouling, blade damage, or compressor degradation.',
      frequencyRange: [8, 14],
    },
    {
      code: 'FM-03',
      abbreviation: 'STP',
      name: 'Spurious Trip / Flame-out',
      description:
        'Turbine trips or flame-out occurs without valid process or safety cause.',
      frequencyRange: [8, 12],
    },
    {
      code: 'FM-06',
      abbreviation: 'ELP',
      name: 'External Leakage — Fuel / Oil',
      description:
        'Leakage of fuel gas, lube oil, or hydraulic fluid through turbine boundary.',
      frequencyRange: [5, 9],
    },
    {
      code: 'FM-14',
      abbreviation: 'PDE',
      name: 'Parameter Deviation',
      description:
        'Operating parameters deviate from design envelope without immediate function loss (creep, off-design operation).',
      frequencyRange: [4, 7],
    },
  ],
  failureMechanisms: [
    {
      code: 'MC-05',
      abbreviation: 'OVS',
      name: 'Hot Gas Path Degradation / Overstress',
      applicableModes: ['FM-04', 'FM-11', 'FM-17'],
    },
    {
      code: 'MC-13',
      abbreviation: 'FOU',
      name: 'Compressor Fouling',
      applicableModes: ['FM-04', 'FM-09', 'FM-11'],
    },
    {
      code: 'MC-11',
      abbreviation: 'BDA',
      name: 'Bearing Damage / Failure',
      applicableModes: ['FM-02', 'FM-09', 'FM-10', 'FM-11'],
    },
    {
      code: 'MC-16',
      abbreviation: 'INS',
      name: 'Instrument / Control Fault',
      applicableModes: ['FM-01', 'FM-03', 'FM-12'],
    },
    {
      code: 'MC-04',
      abbreviation: 'FAT',
      name: 'Thermal / Mechanical Fatigue',
      applicableModes: ['FM-02', 'FM-09', 'FM-17'],
    },
    {
      code: 'MC-17',
      abbreviation: 'LUB',
      name: 'Lubrication Failure',
      applicableModes: ['FM-02', 'FM-09', 'FM-11'],
    },
  ],
};

// ─── Heat Exchanger  (ISO 14224, Table B.15) ─────────────────────

const HEAT_EXCHANGER_PROFILE: ISOEquipmentProfile = {
  classLabel: 'Heat Exchanger',
  taxonomyLevel:
    'Taxonomy Level 6 — Equipment Unit. Static Equipment per ISO 14224:2016, Table B.15.',
  isoTableRef: 'ISO 14224:2016 Table B.15',
  failureModes: [
    {
      code: 'FM-06',
      abbreviation: 'ELP',
      name: 'External Leakage',
      description:
        'Leakage from shell, nozzles, flanges, or gaskets to the external environment.',
      frequencyRange: [20, 30],
    },
    {
      code: 'FM-08',
      abbreviation: 'INL',
      name: 'Internal Leakage (Tube Failure)',
      description:
        'Cross-leakage between shell-side and tube-side due to tube perforation, tube-to-tubesheet joint failure, or baffle bypass.',
      frequencyRange: [18, 25],
    },
    {
      code: 'FM-16',
      abbreviation: 'PLU',
      name: 'Plugged / Blocked / Fouled',
      description:
        'Flow passages partially or fully blocked by scale, fouling, or debris, reducing heat transfer effectiveness.',
      frequencyRange: [12, 20],
    },
    {
      code: 'FM-04',
      abbreviation: 'LOW',
      name: 'Reduced Heat Transfer',
      description:
        'Thermal performance degraded — rising delta-T or outlet temperature deviation.',
      frequencyRange: [10, 16],
    },
    {
      code: 'FM-17',
      abbreviation: 'STD',
      name: 'Structural Deficiency',
      description:
        'Degradation of pressure-containing components (shell wall thinning, tube erosion, nozzle cracking).',
      frequencyRange: [5, 10],
    },
    {
      code: 'FM-14',
      abbreviation: 'PDE',
      name: 'Parameter Deviation',
      description:
        'Operating parameters deviate from design without immediate loss of function (flow maldistribution, vibration-induced tube wear).',
      frequencyRange: [4, 8],
    },
    {
      code: 'FM-13',
      abbreviation: 'SER',
      name: 'Minor In-service Problems',
      description:
        'Minor deficiencies: gasket weeping, insulation damage, corrosion under insulation.',
      frequencyRange: [3, 6],
    },
  ],
  failureMechanisms: [
    {
      code: 'MC-02',
      abbreviation: 'COR',
      name: 'Corrosion',
      applicableModes: ['FM-06', 'FM-08', 'FM-17'],
    },
    {
      code: 'MC-13',
      abbreviation: 'FOU',
      name: 'Fouling / Scaling',
      applicableModes: ['FM-04', 'FM-08', 'FM-16'],
    },
    {
      code: 'MC-03',
      abbreviation: 'ERO',
      name: 'Erosion',
      applicableModes: ['FM-08', 'FM-17'],
    },
    {
      code: 'MC-04',
      abbreviation: 'FAT',
      name: 'Fatigue (Vibration-induced)',
      applicableModes: ['FM-08', 'FM-17'],
    },
    {
      code: 'MC-09',
      abbreviation: 'DEF',
      name: 'Thermal Stress / Deformation',
      applicableModes: ['FM-06', 'FM-08', 'FM-17'],
    },
    {
      code: 'MC-01',
      abbreviation: 'WEA',
      name: 'Wear (Tube–Baffle)',
      applicableModes: ['FM-08', 'FM-14'],
    },
  ],
};

// ─── Vessel – Pressure  (ISO 14224, Table B.14) ─────────────────

const VESSEL_PROFILE: ISOEquipmentProfile = {
  classLabel: 'Vessel – Pressure',
  taxonomyLevel:
    'Taxonomy Level 6 — Equipment Unit. Static Equipment per ISO 14224:2016, Table B.14.',
  isoTableRef: 'ISO 14224:2016 Table B.14',
  failureModes: [
    {
      code: 'FM-06',
      abbreviation: 'ELP',
      name: 'External Leakage',
      description:
        'Leakage from nozzles, flanges, manways, instrument connections, drain/vent valves, or shell/head welds to the external environment.',
      frequencyRange: [25, 35],
    },
    {
      code: 'FM-17',
      abbreviation: 'STD',
      name: 'Structural Deficiency',
      description:
        'Wall thinning, cracking, bulging, pitting, or weld degradation of pressure-containing shell, heads, or nozzles.',
      frequencyRange: [15, 22],
    },
    {
      code: 'FM-08',
      abbreviation: 'INL',
      name: 'Internal Leakage / Internals Failure',
      description:
        'Failure or displacement of internal components (trays, baffles, demisters, distributors) causing process bypass or maldistribution.',
      frequencyRange: [8, 14],
    },
    {
      code: 'FM-16',
      abbreviation: 'PLU',
      name: 'Plugged / Blocked',
      description:
        'Nozzles, drains, instrument tappings, or internal passages blocked by scale, debris, hydrates, or corrosion products.',
      frequencyRange: [7, 12],
    },
    {
      code: 'FM-14',
      abbreviation: 'PDE',
      name: 'Parameter Deviation',
      description:
        'Operating pressure, temperature, or level deviates from design envelope without immediate loss of containment.',
      frequencyRange: [6, 10],
    },
    {
      code: 'FM-04',
      abbreviation: 'LOW',
      name: 'Low / Degraded Performance',
      description:
        'Separation efficiency reduced, liquid carry-over, or gas breakthrough in separators and scrubbers.',
      frequencyRange: [5, 9],
    },
    {
      code: 'FM-13',
      abbreviation: 'SER',
      name: 'Minor In-service Problems',
      description:
        'Minor deficiencies: gasket weeping, insulation damage, corrosion under insulation (CUI), missing or damaged appurtenances.',
      frequencyRange: [4, 8],
    },
  ],
  failureMechanisms: [
    {
      code: 'MC-02',
      abbreviation: 'COR',
      name: 'Corrosion (Internal / External / CUI)',
      applicableModes: ['FM-06', 'FM-08', 'FM-16', 'FM-17'],
    },
    {
      code: 'MC-03',
      abbreviation: 'ERO',
      name: 'Erosion',
      applicableModes: ['FM-08', 'FM-17'],
    },
    {
      code: 'MC-04',
      abbreviation: 'FAT',
      name: 'Fatigue (Pressure Cycling / Thermal)',
      applicableModes: ['FM-06', 'FM-17'],
    },
    {
      code: 'MC-05',
      abbreviation: 'OVS',
      name: 'Overpressure / Overstress',
      applicableModes: ['FM-06', 'FM-14', 'FM-17'],
    },
    {
      code: 'MC-09',
      abbreviation: 'DEF',
      name: 'Creep / Thermal Deformation',
      applicableModes: ['FM-14', 'FM-17'],
    },
    {
      code: 'MC-13',
      abbreviation: 'FOU',
      name: 'Fouling / Scaling / Hydrate Formation',
      applicableModes: ['FM-04', 'FM-08', 'FM-16'],
    },
    {
      code: 'MC-19',
      abbreviation: 'MFG',
      name: 'Manufacturing / Welding Defect',
      applicableModes: ['FM-06', 'FM-17'],
    },
  ],
};

// ─── Profile Registry & Lookup ───────────────────────────────────

const PROFILE_REGISTRY: ISOEquipmentProfile[] = [
  PUMP_PROFILE,
  COMPRESSOR_PROFILE,
  TURBINE_PROFILE,
  HEAT_EXCHANGER_PROFILE,
  VESSEL_PROFILE,
];

/** Keyword → profile mapping for fuzzy asset-name resolution. */
const EQUIPMENT_KEYWORDS: [string, ISOEquipmentProfile][] = [
  ['gas turbine', TURBINE_PROFILE],
  ['turbine', TURBINE_PROFILE],
  ['heat exchanger', HEAT_EXCHANGER_PROFILE],
  ['condenser', HEAT_EXCHANGER_PROFILE],
  ['cooler', HEAT_EXCHANGER_PROFILE],
  ['exchanger', HEAT_EXCHANGER_PROFILE],
  ['separator', VESSEL_PROFILE],
  ['pressure vessel', VESSEL_PROFILE],
  ['vessel', VESSEL_PROFILE],
  ['scrubber', VESSEL_PROFILE],
  ['drum', VESSEL_PROFILE],
  ['compressor', COMPRESSOR_PROFILE],
  ['pump', PUMP_PROFILE],
];

/**
 * Resolves the ISO 14224 equipment profile for a given `isoClass` string
 * or asset name / description.
 *
 * 1. Tries keyword matching (longest-keyword-first) against common equipment terms.
 * 2. Falls back to direct class-label substring matching.
 *
 * Returns `null` when no match is found.
 */
export function getEquipmentProfile(
  isoClass: string | undefined | null,
): ISOEquipmentProfile | null {
  if (!isoClass) return null;

  const normalised = isoClass.toLowerCase().trim();

  for (const [keyword, profile] of EQUIPMENT_KEYWORDS) {
    if (normalised.includes(keyword)) return profile;
  }

  const normDash = normalised.replace(/\s*[–—-]\s*/g, '-');
  for (const profile of PROFILE_REGISTRY) {
    const profileKey = profile.classLabel
      .toLowerCase()
      .replace(/\s*[–—-]\s*/g, '-')
      .trim();
    if (
      normDash === profileKey ||
      normDash.includes(profileKey) ||
      profileKey.includes(normDash)
    ) {
      return profile;
    }
  }

  return null;
}
