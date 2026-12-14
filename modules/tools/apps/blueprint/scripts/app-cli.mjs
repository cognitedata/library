#!/usr/bin/env node
/**
 * The Cognite CLI's `apps` commands with the project's own app name and id.
 *
 *   npm run app -- --project <project> -- apps status
 *   npm run app -- --project <project> --dry-run -- apps metadata update
 *
 * See scripts/lib/app-cli.mjs for why a bare `npx @cognite/cli apps …` is wrong in this repo.
 */
import { parseAppCliArgs, runAppCli } from "./lib/app-cli.mjs";
import { ROOT } from "./lib/deploy-utils.mjs";

try {
  const { project, dryRun, cliArgs } = parseAppCliArgs(process.argv.slice(2));
  process.exitCode = runAppCli({ root: ROOT, project, cliArgs, dryRun });
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}
