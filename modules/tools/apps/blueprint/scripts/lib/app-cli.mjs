/**
 * Runs the Cognite CLI's `apps …` commands for one project with that project's app identity.
 *
 * The CLI reads only the top-level `name` / `externalId` / `description` of ./app.json (`-d`
 * picks the org, project and credentials, nothing else), so a bare `npx @cognite/cli apps deploy
 * -d <project>` on a project that overrides the app id would deploy this repo as "Blueprint" / `blueprint` and
 * create a second app there. Here the CLI runs in a staging folder whose app.json carries the project's resolved
 * identity (app-identity.mjs); every other top-level entry (dist, manifest.json, package.json,
 * package-lock.json, .cognite-bundles, …) is a symlink to the repo, so bundles and signatures
 * still land in the repo. The repo's own app.json is never rewritten.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { appJsonForProject } from "./app-identity.mjs";

/** The CLI commands that read app.json's identity, and so must run through here. */
export const APP_CLI_COMMANDS = Object.freeze([
  "deploy",
  "sign",
  "publish",
  "activate",
  "status",
  "metadata",
  "submit",
]);

/** The CLI package and version the scripts run. */
export const COGNITE_CLI = "@cognite/cli@latest";

/** Top-level entries never linked into the staging folder. */
const NOT_STAGED = new Set(["app.json", ".git"]);

const BUNDLES_DIR = ".cognite-bundles";

/** `deploy` alone stands for this (what `npm run deploy` runs). */
export const DEPLOY_SHORTHAND = Object.freeze(["apps", "deploy", "--interactive"]);

/**
 * `[deploy] --project <p> [--dry-run] [-- <cli args>]`: the CLI args start with `apps`; `deploy`
 * alone stands for `apps deploy --interactive`.
 *
 * @param {string[]} argv
 */
export function parseAppCliArgs(argv) {
  const split = argv.indexOf("--");
  const own = split === -1 ? argv : argv.slice(0, split);
  let cliArgs = split === -1 ? [] : argv.slice(split + 1);
  let project;
  let dryRun = false;
  let shorthand = false;
  for (let i = 0; i < own.length; i++) {
    if (own[i] === "--project") project = own[++i];
    else if (own[i].startsWith("--project=")) project = own[i].slice("--project=".length);
    else if (own[i] === "--dry-run") dryRun = true;
    else if (own[i] === "deploy") shorthand = true;
    else
      throw new Error(`Unknown option ${own[i]}. Usage: --project <project> -- apps <command> …`);
  }
  if (shorthand) {
    if (cliArgs.length > 0) throw new Error('Use either "deploy" or "-- apps …", not both.');
    cliArgs = [...DEPLOY_SHORTHAND];
  }
  if (!project) throw new Error("Pass --project <project>: the app's name and id depend on it.");
  if (cliArgs[0] !== "apps" || !APP_CLI_COMMANDS.includes(cliArgs[1])) {
    throw new Error(
      `Expected "-- apps <${APP_CLI_COMMANDS.join("|")}> …" after the options, got "${cliArgs.join(" ")}".`
    );
  }
  return { project, dryRun, cliArgs };
}

/** @param {string[]} args @param {string[]} names */
function optionValue(args, names) {
  for (let i = 0; i < args.length; i++) {
    for (const name of names) {
      if (args[i] === name) return args[i + 1];
      if (args[i].startsWith(`${name}=`)) return args[i].slice(name.length + 1);
    }
  }
  return undefined;
}

/**
 * The CLI args with the deployment target pinned to `project`: `-d <project>` is added when no
 * target is given; a `-d` / `--deployment` / `--project` naming another project is refused.
 *
 * @param {string[]} cliArgs
 * @param {string} project
 * @param {Array<{ org?: string, project?: string }>} deployments
 */
export function pinDeploymentTarget(cliArgs, project, deployments) {
  const explicitProject = optionValue(cliArgs, ["--project"]);
  if (explicitProject !== undefined) {
    if (explicitProject !== project) {
      throw new Error(
        `--project ${explicitProject} does not match --project ${project} given to app-cli.`
      );
    }
    return cliArgs;
  }
  const target = optionValue(cliArgs, ["-d", "--deployment"]);
  if (target !== undefined) {
    const entry = /^\d+$/.test(target)
      ? deployments[Number(target)]
      : deployments.find((d) => d.project === target || `${d.org}/${d.project}` === target);
    if (entry?.project !== project) {
      throw new Error(`-d ${target} is not project ${project}; drop it, app-cli sets the target.`);
    }
    return cliArgs;
  }
  if (!deployments.some((d) => d.project === project)) {
    throw new Error(
      `app.json lists no deployment for ${project}: add one, or pass --org, --project and --base-url.`
    );
  }
  return [...cliArgs, "-d", project];
}

/**
 * `apps deploy` builds the app first. Run in the staging folder, vite follows the links back to
 * the repo and refuses index.html as a file outside its root, so the build runs in the repo and
 * the CLI gets `--skip-build` (it then bundles the repo's dist through the link).
 *
 * @param {string[]} cliArgs
 * @returns {{ args: string[], buildInRepo: boolean }}
 */
export function withRepoBuild(cliArgs) {
  const deploys = cliArgs[0] === "apps" && cliArgs[1] === "deploy";
  if (!deploys || cliArgs.includes("--skip-build")) return { args: cliArgs, buildInRepo: false };
  return { args: [...cliArgs, "--skip-build"], buildInRepo: true };
}

/**
 * Makes the staging folder: app.json resolved for `project`, everything else linked to `root`.
 *
 * @param {string} root the repo (app) folder
 * @param {string} project
 * @param {string} [parentDir] where to create the folder (the OS temp folder by default)
 * @returns {string} the staging folder
 */
export function stageAppFolder(root, project, parentDir = os.tmpdir()) {
  const appJson = JSON.parse(fs.readFileSync(path.join(root, "app.json"), "utf8"));
  // Bundles must land in the repo: link a folder that exists.
  fs.mkdirSync(path.join(root, BUNDLES_DIR), { recursive: true });
  const stage = fs.mkdtempSync(path.join(parentDir, "app-cli-"));
  fs.writeFileSync(
    path.join(stage, "app.json"),
    `${JSON.stringify(appJsonForProject(appJson, project), null, 2)}\n`
  );
  for (const entry of fs.readdirSync(root)) {
    if (NOT_STAGED.has(entry)) continue;
    fs.symlinkSync(path.join(root, entry), path.join(stage, entry));
  }
  return stage;
}

/** Removes a staging folder: its links, never what they point at. */
export function removeStage(stage) {
  for (const entry of fs.readdirSync(stage)) fs.unlinkSync(path.join(stage, entry));
  fs.rmdirSync(stage);
}

/**
 * Runs `npx @cognite/cli <cliArgs>` for `project` with its identity. Returns the exit code.
 *
 * @param {{ root: string, project: string, cliArgs: string[], dryRun?: boolean,
 *   spawn?: typeof spawnSync, log?: (line: string) => void }} options
 */
export function runAppCli({
  root,
  project,
  cliArgs,
  dryRun = false,
  spawn = spawnSync,
  log = console.log,
}) {
  const appJson = JSON.parse(fs.readFileSync(path.join(root, "app.json"), "utf8"));
  const identity = appJsonForProject(appJson, project);
  const { args, buildInRepo } = withRepoBuild(
    pinDeploymentTarget(cliArgs, project, appJson.deployments ?? [])
  );
  const mode = dryRun ? "[dry-run]" : "[exec]";
  log(`App for ${project}: "${identity.name}" (${identity.externalId})`);
  if (buildInRepo) log(`${mode} npm run build (in the repo)`);
  log(`${mode} npx ${COGNITE_CLI} ${args.join(" ")}`);
  if (dryRun) return 0;
  if (buildInRepo) {
    const build = spawn("npm", ["run", "build"], { cwd: root, stdio: "inherit" });
    if (build.error) throw build.error;
    if (build.status !== 0) return build.status ?? 1;
  }
  const stage = stageAppFolder(root, project);
  try {
    const result = spawn("npx", [COGNITE_CLI, ...args], { cwd: stage, stdio: "inherit" });
    if (result.error) throw result.error;
    return result.status ?? 1;
  } finally {
    removeStage(stage);
  }
}
