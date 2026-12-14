#!/usr/bin/env node
import { spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

/** @type {string} App root — where app.json and package.json live */
export const ROOT = path.resolve(__dirname, "../..");

/** @type {string} Repo root (parent of app folder; .venv often lives here) */
export const REPO_ROOT = path.resolve(ROOT, "..");

/**
 * `.env` locations for deploy, lowest priority first.
 * Repo root is opt-in only (`BLUEPRINT_LOAD_REPO_ENV=1`) so monorepo parent `.env`
 * files do not leak vars (e.g. stale IDP_SCOPES) into blueprint deploy.
 *
 * @returns {string[]}
 */
export function getDeployEnvCandidates() {
  const candidates = [path.join(ROOT, ".env")];
  if (process.env.BLUEPRINT_LOAD_REPO_ENV === "1") {
    return [path.join(REPO_ROOT, ".env"), ...candidates];
  }
  return candidates;
}

/** @deprecated Use getDeployEnvCandidates() — kept for tests that pass explicit paths */
export const DEPLOY_ENV_CANDIDATES = getDeployEnvCandidates();

/**
 * Load deploy credentials from known `.env` locations into `process.env`.
 * Later files override earlier ones. Keys only present in skipped files are not loaded.
 *
 * @param {{ candidates?: readonly string[] }} [options]
 * @returns {string[]} Absolute paths that were loaded
 */
export function loadDeployEnv(options = {}) {
  const candidates = options.candidates ?? getDeployEnvCandidates();
  /** @type {string[]} */
  const loaded = [];
  let override = false;

  for (const candidate of candidates) {
    if (!fs.existsSync(candidate)) {
      continue;
    }

    const result = dotenv.config({ path: candidate, override });
    if (result.error) {
      throw new Error(`Failed to load ${candidate}: ${result.error.message}`);
    }

    loaded.push(candidate);
    override = true;
  }

  return loaded;
}

/**
 * @typedef {object} DeployCliArgs
 * @property {boolean} dryRun
 * @property {boolean} agentsOnly
 * @property {boolean} appOnly
 * @property {boolean} interactive
 * @property {string | undefined} project
 * @property {number} deploymentIndex
 * @property {boolean} help
 */

/**
 * @typedef {object} AppDeployment
 * @property {string} org
 * @property {string} project
 * @property {string} baseUrl
 * @property {string} cluster
 * @property {boolean} [published]
 * @property {string} [deployClientId]
 * @property {string} [deploySecretName]
 * @property {"cdf" | "entra_id"} [idpType]
 * @property {string} [tenantId]
 */

/**
 * @param {string[]} [argv]
 * @returns {DeployCliArgs}
 */
export function parseArgs(argv = process.argv.slice(2)) {
  /** @type {DeployCliArgs} */
  const result = {
    dryRun: false,
    agentsOnly: false,
    appOnly: false,
    interactive: false,
    project: undefined,
    deploymentIndex: 0,
    help: false,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--dry-run") {
      result.dryRun = true;
    } else if (arg === "--agents-only") {
      result.agentsOnly = true;
    } else if (arg === "--app-only") {
      result.appOnly = true;
    } else if (arg === "--interactive") {
      result.interactive = true;
    } else if (arg === "--help" || arg === "-h") {
      result.help = true;
    } else if (arg === "--project") {
      const value = argv[++i];
      if (!value) {
        throw new Error("--project requires a value");
      }
      result.project = value;
    } else if (arg === "--deployment-index" || arg === "-d") {
      const value = argv[++i];
      if (value === undefined) {
        throw new Error(`${arg} requires a value`);
      }
      const index = Number(value);
      if (!Number.isInteger(index) || index < 0) {
        throw new Error(`${arg} must be a non-negative integer`);
      }
      result.deploymentIndex = index;
    } else if (arg.startsWith("-")) {
      throw new Error(`Unknown option: ${arg}`);
    } else {
      throw new Error(`Unexpected argument: ${arg}`);
    }
  }

  return result;
}

/**
 * @returns {ReturnType<typeof readAppJson>}
 */
export function readAppJson() {
  const appJsonPath = path.join(ROOT, "app.json");
  const raw = fs.readFileSync(appJsonPath, "utf8");
  return JSON.parse(raw);
}

/**
 * @param {string} baseUrl
 * @returns {string}
 */
export function clusterFromBaseUrl(baseUrl) {
  const clusterMatch = baseUrl.match(/https:\/\/([^.]+)\.cognitedata\.com/);
  if (clusterMatch) {
    return clusterMatch[1];
  }
  return "api";
}

/**
 * @param {ReturnType<typeof readAppJson>} appJson
 * @param {{ project?: string, deploymentIndex?: number }} [options]
 * @returns {AppDeployment}
 */
export function resolveDeployment(appJson, options = {}) {
  const deployments = appJson.deployments ?? [];
  if (deployments.length === 0) {
    throw new Error("app.json has no deployments[] entries");
  }

  let deployment;
  if (options.project) {
    deployment = deployments.find((entry) => entry.project === options.project);
    if (!deployment) {
      throw new Error(`No deployment in app.json matches project "${options.project}"`);
    }
  } else {
    const index = options.deploymentIndex ?? 0;
    deployment = deployments[index];
    if (!deployment) {
      throw new Error(`No deployment at index ${index} in app.json`);
    }
  }

  const baseUrl = deployment.baseUrl ?? "https://api.cognitedata.com";
  const cluster = deployment.cluster ?? clusterFromBaseUrl(baseUrl);

  return {
    ...deployment,
    baseUrl,
    cluster,
  };
}

/**
 * @param {AppDeployment} deployment
 * @returns {NodeJS.ProcessEnv}
 */
export function buildToolkitEnv(deployment) {
  const provider = process.env.PROVIDER ?? "entra_id";
  const env = {
    ...process.env,
    CDF_PROJECT: deployment.project,
    CDF_CLUSTER: deployment.cluster,
    CDF_URL: deployment.baseUrl,
    LOGIN_FLOW: process.env.LOGIN_FLOW ?? "client_credentials",
    PROVIDER: provider,
  };

  // Entra client_credentials requires `https://{cluster}.cognitedata.com/.default`.
  // Stale IDP_SCOPES from other projects (e.g. Cognito) break token acquisition.
  if (provider === "entra_id") {
    env.IDP_SCOPES = `https://${deployment.cluster}.cognitedata.com/.default`;
  }

  return env;
}

/**
 * Resolve `${ENV_VAR}` placeholders from app.json (same pattern as toolkit config.dev.yaml).
 *
 * @param {string | undefined} value
 * @returns {string}
 */
export function resolveDeployEnvValue(value) {
  if (value == null) {
    return "";
  }

  const trimmed = String(value).trim();
  if (!trimmed) {
    return "";
  }

  if (trimmed.startsWith("${") && trimmed.endsWith("}")) {
    const envKey = trimmed.slice(2, -1);
    return process.env[envKey]?.trim() ?? "";
  }

  return trimmed;
}

/**
 * Resolve Flows app deploy credentials from app.json with toolkit .env fallbacks.
 * Dune deploy looks up the secret via `deploySecretName` as an env var name.
 *
 * @param {AppDeployment} deployment
 * @returns {AppDeployment & { deployClientId: string, deploySecretName: string, idpType?: string, tenantId?: string }}
 */
export function resolveAppDeployCredentials(deployment) {
  const deployClientId =
    resolveDeployEnvValue(deployment.deployClientId) ||
    process.env.DEPLOY_CLIENT_ID?.trim() ||
    process.env.IDP_CLIENT_ID?.trim() ||
    "";

  const deploySecretName =
    resolveDeployEnvValue(deployment.deploySecretName) ||
    process.env.DEPLOY_SECRET_NAME?.trim() ||
    "IDP_CLIENT_SECRET";

  const tenantId =
    resolveDeployEnvValue(deployment.tenantId) ||
    process.env.DEPLOY_TENANT_ID?.trim() ||
    process.env.IDP_TENANT_ID?.trim() ||
    "";

  const provider =
    resolveDeployEnvValue(deployment.idpType) ||
    process.env.DEPLOY_IDP_TYPE?.trim() ||
    process.env.PROVIDER?.trim();

  let idpType = provider;
  if (!idpType) {
    if (tenantId) {
      idpType = "entra_id";
    } else {
      idpType = "cdf";
    }
  }

  return {
    ...deployment,
    deployClientId,
    deploySecretName,
    idpType,
    tenantId: tenantId || undefined,
  };
}

/**
 * @param {ReturnType<typeof resolveAppDeployCredentials>} deployment
 */
export function assertAppDeployCredentials(deployment) {
  /** @type {string[]} */
  const missing = [];

  if (!deployment.deployClientId) {
    missing.push("deployClientId (app.json, DEPLOY_CLIENT_ID, or IDP_CLIENT_ID in .env)");
  }

  const secretName = deployment.deploySecretName;
  const hasSecret =
    Boolean(process.env.DEPLOYMENT_SECRET?.trim()) ||
    Boolean(secretName && process.env[secretName]?.trim());

  if (!hasSecret) {
    missing.push(`${secretName || "IDP_CLIENT_SECRET"} (or DEPLOYMENT_SECRET) in .env`);
  }

  if (deployment.idpType === "entra_id" && !deployment.tenantId) {
    missing.push("tenantId (IDP_TENANT_ID in .env)");
  }

  if (missing.length > 0) {
    const target = `${deployment.org}/${deployment.project}`;
    throw new Error(
      `Deployment ${target} is missing app deploy credentials: ${missing.join("; ")}. Use \`npm run deploy -- --interactive\` for browser-based authentication instead.`
    );
  }
}

/**
 * @returns {string}
 */
export function resolveCdfBin() {
  if (process.env.CDF_BIN) {
    return process.env.CDF_BIN;
  }

  const venvCandidates = [
    path.join(ROOT, ".venv", "bin", "cdf"),
    path.join(REPO_ROOT, ".venv", "bin", "cdf"),
  ];

  for (const candidate of venvCandidates) {
    if (fs.existsSync(candidate)) {
      return candidate;
    }
  }

  return "cdf";
}

/**
 * @param {string} command
 * @param {string[]} args
 * @param {{ cwd?: string, env?: NodeJS.ProcessEnv, dryRun?: boolean, label?: string }} [options]
 * @returns {Promise<number>}
 */
export function run(command, args, options = {}) {
  const { cwd, env = process.env, dryRun = false, label } = options;
  const cmdLine = [command, ...args].join(" ");
  const message = label ?? cmdLine;

  console.log(`${dryRun ? "[dry-run]" : "[exec]"} ${message}`);

  if (dryRun) {
    return Promise.resolve(0);
  }

  return new Promise((resolve, reject) => {
    const child = spawn(command, args, {
      cwd,
      env,
      stdio: "inherit",
      shell: false,
    });

    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) {
        resolve(code ?? 0);
        return;
      }
      reject(new Error(`Command failed (${code ?? "unknown"}): ${message}`));
    });
  });
}

export function printDeployHelp() {
  console.log(`Usage: npm run deploy -- [options]

Deploy the Blueprint Flows app using app.json as the source of truth.

Environment:
  Loads .env from app folder (${path.join(ROOT, ".env")}).
  Set BLUEPRINT_LOAD_REPO_ENV=1 to also load repo root (${path.join(REPO_ROOT, ".env")}).
  App deploy (non-interactive) resolves deployments[] credential placeholders from .env:
    deployClientId: \${IDP_CLIENT_ID}, deploySecretName: IDP_CLIENT_SECRET, tenantId: \${IDP_TENANT_ID}

Options:
  --dry-run              Print commands without executing
  --interactive          Use browser auth for apps deploy
  --project <name>       Deployment target from app.json deployments[]
  --deployment-index, -d <n>  Deployment index in app.json (default: 0)
  --help, -h             Show this help
`);
}
