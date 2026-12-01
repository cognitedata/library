import {
  TOOLKIT_DIR,
  assertCommand,
  readToolkitConfig,
  run,
} from './deploy-utils.mjs';
import { runValidateAgentIds } from './run-validate-agent-ids.mjs';

/**
 * Build and deploy CDF toolkit agents (query-only — no Python sync).
 *
 * Toolkit v0.8: `--config-yaml` is valid on `cdf build` only. The target CDF
 * project is selected during build; `cdf deploy` reads artifacts from `build/`.
 *
 * @param {import('./deploy-utils.mjs').DeployOptions} options
 */
export function deployAgents(options) {
  const { env, dryRun } = options;
  const configFile = `config.${env}.yaml`;
  const toolkitConfig = readToolkitConfig(env);

  runValidateAgentIds();

  if (!dryRun) {
    assertCommand(
      'cdf',
      'Install Cognite Toolkit: https://docs.cognite.com/cdf/deploy/cdf_toolkit/',
    );
  }

  console.log(`\nDeploying agents to CDF project "${toolkitConfig.project}" (${configFile})`);

  run(`cdf build --config-yaml=${configFile}`, TOOLKIT_DIR, { dryRun });
  run('cdf deploy', TOOLKIT_DIR, { dryRun });
}
