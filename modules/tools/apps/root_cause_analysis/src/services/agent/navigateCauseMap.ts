import causeMapData from '@/assets/merged_cause_maps.json';
import { pushCauseMapLevel } from '@/stores/causeMapStore';

const FAILURE_MODE_LABELS: Record<string, string> = {
  AIR: 'Abnormal Instrument Reading',
  BRD: 'Breakdown',
  ELP: 'External Leakage — Process',
  ELU: 'External Leakage — Utility',
  ERO: 'Erratic Output',
  FTS: 'Failure to Start',
  HIO: 'High Output',
  IHT: 'Inherent',
  INL: 'Internal Leakage',
  LOO: 'Looseness',
  NOI: 'Abnormal Noise',
  OHE: 'Overheating',
  OTH: 'Other',
  PDE: 'Parameter Deviation',
  PLU: 'Plugged / Blocked',
  SER: 'Minor In-Service Problems',
  STD: 'Structural Deficiency',
  STP: 'Spurious Trip',
  UNK: 'Unknown',
  UST: 'Unstable',
  VIB: 'Abnormal Vibration',
};

type CauseMapValue = CauseMapNode | null | number | string | string[];

interface CauseMapNode {
  [key: string]: CauseMapValue;
}

function isCauseMapNode(value: unknown): value is CauseMapNode {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }

  return Object.values(value).every(
    (entry) =>
      typeof entry === 'number' ||
      typeof entry === 'string' ||
      entry === null ||
      (Array.isArray(entry) && entry.every((item) => typeof item === 'string')) ||
      isCauseMapNode(entry),
  );
}

const causeMapRoot: CauseMapNode = isCauseMapNode(causeMapData) ? causeMapData : {};

export interface CauseMapEvaluationInput {
  key: string;
  label: string;
  relevant: boolean;
  reason: string;
  failureRate?: number;
}

function lookupCauseMapNode(path: string[]): CauseMapNode | null {
  let node: unknown = causeMapRoot;
  for (const key of path) {
    if (!isCauseMapNode(node) || !(key in node)) {
      return null;
    }
    node = node[key];
  }
  return isCauseMapNode(node) ? node : null;
}

function describeNextLevel(node: CauseMapNode): string {
  const entries = Object.entries(node).filter(([k]) => k !== 'Failure Rate');

  if (entries.length === 0) return 'No further sub-sections available.';

  const isLeafLevel = entries.every(([, v]) => Array.isArray(v) || typeof v === 'string');

  if (isLeafLevel) {
    const lines = entries.map(([category, values]) => {
      const items = Array.isArray(values) ? values.join(', ') : String(values);
      return `- ${category}: ${items}`;
    });
    return `Root cause categories:\n${lines.join('\n')}`;
  }

  const lines = entries.map(([key, value]) => {
    const label = FAILURE_MODE_LABELS[key] || key;
    const rate =
      isCauseMapNode(value) && 'Failure Rate' in value
        ? ` (Failure Rate: ${value['Failure Rate']})`
        : '';
    return `- ${key}: ${label}${rate}`;
  });
  return `Available items at the next level:\n${lines.join('\n')}`;
}

/** Handles the navigate_cause_map client tool — updates UI store and returns next level to the agent. */
export function handleNavigateCauseMap(args: Record<string, unknown>): {
  ok: boolean;
  text: string;
} {
  const levelName = String(args.level_name || 'Unknown Level');
  const parentPath = (args.parent_path as string[]) || [];
  const selectedKey = String(args.selected_key || '');
  const evaluations = (args.evaluations as CauseMapEvaluationInput[]) || [];

  if (!selectedKey || evaluations.length === 0) {
    return {
      ok: false,
      text: "Both 'evaluations' (non-empty array) and 'selected_key' are required.",
    };
  }

  const parentNode =
    parentPath.length > 0
      ? lookupCauseMapNode(parentPath)
      : causeMapRoot;

  const enrichedEvals = evaluations.map((e) => {
    let failureRate = e.failureRate;
    if (failureRate == null && parentNode) {
      const child = parentNode[e.key];
      if (isCauseMapNode(child) && typeof child['Failure Rate'] === 'number') {
        failureRate = child['Failure Rate'];
      }
    }
    return { ...e, failureRate };
  });

  pushCauseMapLevel({
    name: levelName,
    evaluations: enrichedEvals,
    selectedKey,
  });

  const selectedPath = [...parentPath, selectedKey];
  const selectedNode = lookupCauseMapNode(selectedPath);

  if (!selectedNode) {
    return {
      ok: true,
      text: `Selected "${selectedKey}" at level "${levelName}". No further sub-sections found — you have reached the end of the cause map for this path.`,
    };
  }

  const nextDescription = describeNextLevel(selectedNode);

  return {
    ok: true,
    text: `Selected "${selectedKey}" at level "${levelName}".\n\n${nextDescription}\n\nIf there are more levels to evaluate, call navigate_cause_map again with the updated parent_path: ${JSON.stringify(selectedPath)}`,
  };
}

export function executeRcaClientTool(action: Record<string, unknown>): {
  ok: boolean;
  text: string;
} {
  const clientTool = (action.clientTool as Record<string, unknown>) || {};
  const toolName = String(clientTool.name || '');

  if (toolName === 'navigate_cause_map') {
    const argsStr = clientTool.arguments || '{}';
    let args: Record<string, unknown>;
    try {
      args =
        typeof argsStr === 'string'
          ? (JSON.parse(argsStr) as Record<string, unknown>)
          : (argsStr as Record<string, unknown>) || {};
    } catch {
      args = {};
    }
    return handleNavigateCauseMap(args);
  }

  return { ok: false, text: `Unsupported client tool: ${toolName || 'unknown'}` };
}
