import { validateAgentIds } from './validateAgentIds';

try {
  validateAgentIds();
  console.log('✓ Agent IDs in app.json match toolkit YAML');
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`✗ Agent ID validation failed:\n${message}`);
  process.exit(1);
}
