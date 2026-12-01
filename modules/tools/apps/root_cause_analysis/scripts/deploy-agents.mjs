#!/usr/bin/env node
import { deployAgents } from './lib/deploy-agents.mjs';
import { parseArgs } from './lib/deploy-utils.mjs';

try {
  const options = parseArgs(process.argv.slice(2));
  deployAgents(options);
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`\n✗ ${message}`);
  process.exit(1);
}
