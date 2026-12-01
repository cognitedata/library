import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';

import { describe, expect, it } from 'vitest';

import { appAgents } from './appAgents';
import {
  readExternalIdFromAgentYaml,
  validateAgentIds,
} from './validateAgentIds';

describe('appAgents', () => {
  it('resolves agent IDs from app.json', () => {
    expect(appAgents.dataRetrievalId).toBe('rca-data-retrieval');
    expect(appAgents.rcaAnalysisId).toBe('rca-analysis');
  });
});

describe(validateAgentIds.name, () => {
  it('passes when app.json defaultAgentIds match toolkit YAML externalIds', () => {
    expect(() => validateAgentIds()).not.toThrow();
  });

  it('reads externalId from agent YAML', () => {
    const yamlPath = path.join(
      process.cwd(),
      'toolkit/modules/rca_troubleshooting/agents/rca-data-retrieval.Agent.yaml',
    );
    expect(readExternalIdFromAgentYaml(yamlPath)).toBe('rca-data-retrieval');
  });

  it('fails when app.json references an unknown agent externalId', () => {
    const tempDir = mkdtempSync(path.join(tmpdir(), 'rca-agent-ids-'));
    const appJsonPath = path.join(tempDir, 'app.json');
    writeFileSync(
      appJsonPath,
      JSON.stringify({
        application: {
          defaultAgentIds: {
            dataRetrieval: 'missing-agent',
            rcaAnalysis: 'rca-analysis',
          },
        },
      }),
    );

    expect(() => validateAgentIds({ appJsonPath })).toThrow(
      /application\.defaultAgentIds\.dataRetrieval is "missing-agent"/,
    );
  });
});
