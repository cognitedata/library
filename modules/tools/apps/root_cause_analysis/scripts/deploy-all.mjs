#!/usr/bin/env node
import { deployAgents } from './lib/deploy-agents.mjs';
import {
  ROOT,
  parseArgs,
  readAppJson,
  readToolkitConfig,
  resolveDeployment,
  run,
} from './lib/deploy-utils.mjs';

const COGNITE_CLI = 'npx @cognite/cli@latest';

try {
  const options = parseArgs(process.argv.slice(2));
  const { agentsOnly, appOnly, skipTests, skipBuild, nonInteractive, dryRun, env } = options;

  if (!appOnly) {
    deployAgents(options);
  }

  if (agentsOnly) {
    process.exit(0);
  }

  if (!skipTests) {
    run('npm test', ROOT, { dryRun });
  }

  if (!skipBuild) {
    run('npm run build', ROOT, { dryRun });
  }

  const appJson = readAppJson();
  const toolkitConfig = readToolkitConfig(env);
  const deployment = resolveDeployment(appJson, {
    deployment: options.deployment,
    project: toolkitConfig.project,
  });

  const deployParts = [`${COGNITE_CLI} apps deploy`, '--skip-build'];

  if (deployment.published) {
    deployParts.push('--published');
  }

  if (nonInteractive) {
    deployParts.push('-d', deployment.project);
  } else {
    deployParts.push('--interactive');
    if (deployment.org) deployParts.push('--org', deployment.org);
    if (deployment.baseUrl) deployParts.push('--base-url', deployment.baseUrl);
    if (deployment.project) deployParts.push('--project', deployment.project);
    if (options.deployment !== undefined) {
      deployParts.push('-d', options.deployment);
    }
  }

  console.log(
    `\nDeploying Flows app "${appJson.externalId}" to ${deployment.org}/${deployment.project}`,
  );

  run(deployParts.join(' '), ROOT, { dryRun });
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  console.error(`\n✗ ${message}`);
  process.exit(1);
}
