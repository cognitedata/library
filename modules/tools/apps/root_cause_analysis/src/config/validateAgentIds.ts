import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { REQUIRED_AGENT_SLOTS, type AgentSlot } from './appAgents';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

export const ROOT = path.resolve(__dirname, '../..');
export const AGENTS_YAML_DIR = path.join(ROOT, 'toolkit/modules/rca_troubleshooting/agents');
export const DEFAULT_APP_JSON_PATH = path.join(ROOT, 'app.json');

export function readExternalIdFromAgentYaml(filePath: string): string {
  const content = readFileSync(filePath, 'utf8');
  const match = content.match(/^externalId:\s*(.+)$/m);
  if (!match?.[1]) {
    throw new Error(`No externalId found in ${filePath}`);
  }
  return match[1].trim();
}

export function readToolkitAgentExternalIds(agentsDir: string = AGENTS_YAML_DIR): Set<string> {
  const files = readdirSync(agentsDir).filter((name) => name.endsWith('.Agent.yaml'));
  if (files.length === 0) {
    throw new Error(`No agent YAML files found in ${agentsDir}`);
  }
  return new Set(files.map((name) => readExternalIdFromAgentYaml(path.join(agentsDir, name))));
}

export interface ValidateAgentIdsOptions {
  appJsonPath?: string;
  agentsDir?: string;
}

export function validateAgentIds(options: ValidateAgentIdsOptions = {}): void {
  const appJsonPath = options.appJsonPath ?? DEFAULT_APP_JSON_PATH;
  const agentsDir = options.agentsDir ?? AGENTS_YAML_DIR;

  const appJson = JSON.parse(readFileSync(appJsonPath, 'utf8')) as {
    application?: { defaultAgentIds?: Partial<Record<AgentSlot, string>> };
  };
  const configured = appJson.application?.defaultAgentIds ?? {};
  const toolkitIds = readToolkitAgentExternalIds(agentsDir);
  const errors: string[] = [];

  for (const slot of REQUIRED_AGENT_SLOTS) {
    const id = configured[slot]?.trim();
    if (!id) {
      errors.push(`Missing application.defaultAgentIds.${slot} in ${appJsonPath}`);
      continue;
    }
    if (!toolkitIds.has(id)) {
      errors.push(
        `application.defaultAgentIds.${slot} is "${id}" but no toolkit agent YAML in ${agentsDir} defines that externalId`,
      );
    }
  }

  const referencedIds = new Set(
    REQUIRED_AGENT_SLOTS.map((slot) => configured[slot]?.trim()).filter(Boolean),
  );
  for (const toolkitId of toolkitIds) {
    if (!referencedIds.has(toolkitId)) {
      errors.push(
        `Toolkit agent "${toolkitId}" is not referenced in application.defaultAgentIds (${appJsonPath})`,
      );
    }
  }

  if (errors.length > 0) {
    throw new Error(errors.join('\n'));
  }
}
