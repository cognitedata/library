import { spawnSync } from 'node:child_process';

import { ROOT } from './deploy-utils.mjs';

export function runValidateAgentIds() {
  const result = spawnSync(
    'npx',
    ['vite-node', 'src/config/runValidateAgentIdsCli.ts'],
    {
      cwd: ROOT,
      stdio: 'inherit',
      shell: process.platform === 'win32',
    },
  );

  if (result.status !== 0) {
    process.exit(result.status ?? 1);
  }
}
