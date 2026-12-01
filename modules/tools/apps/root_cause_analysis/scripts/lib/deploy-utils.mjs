import { execSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

export const ROOT = path.resolve(__dirname, '../..');
export const TOOLKIT_DIR = path.join(ROOT, 'toolkit');

/**
 * @typedef {Object} DeployOptions
 * @property {'dev' | 'prod'} env
 * @property {boolean} nonInteractive
 * @property {boolean} agentsOnly
 * @property {boolean} appOnly
 * @property {boolean} skipTests
 * @property {boolean} skipBuild
 * @property {boolean} dryRun
 * @property {string | undefined} deployment
 */

/** @param {string[]} argv */
export function parseArgs(argv) {
  /** @type {DeployOptions} */
  const options = {
    env: 'dev',
    nonInteractive: false,
    agentsOnly: false,
    appOnly: false,
    skipTests: false,
    skipBuild: false,
    dryRun: false,
    deployment: undefined,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];

    if (arg === '--help' || arg === '-h') {
      printHelp();
      process.exit(0);
    }

    if (arg === '--env') {
      const value = argv[++i];
      if (!value || !['dev', 'prod'].includes(value)) {
        throw new Error('--env must be "dev" or "prod"');
      }
      options.env = value;
      continue;
    }

    if (arg === '--deployment' || arg === '-d') {
      const value = argv[++i];
      if (!value) throw new Error(`${arg} requires a deployment target`);
      options.deployment = value;
      continue;
    }

    if (arg === '--non-interactive') {
      options.nonInteractive = true;
      continue;
    }
    if (arg === '--agents-only') {
      options.agentsOnly = true;
      continue;
    }
    if (arg === '--app-only') {
      options.appOnly = true;
      continue;
    }
    if (arg === '--skip-tests') {
      options.skipTests = true;
      continue;
    }
    if (arg === '--skip-build') {
      options.skipBuild = true;
      continue;
    }
    if (arg === '--dry-run') {
      options.dryRun = true;
      continue;
    }

    throw new Error(`Unknown argument: ${arg}`);
  }

  if (options.agentsOnly && options.appOnly) {
    throw new Error('Use only one of --agents-only or --app-only');
  }

  return options;
}

function printHelp() {
  console.log(`Usage:
  node scripts/deploy-all.mjs [options]
  node scripts/deploy-agents.mjs [options]

Options:
  --env <dev|prod>       Toolkit config file (default: dev → config.dev.yaml)
  --deployment, -d <id>  app.json deployment target (index or project name)
  --non-interactive      CI mode: no browser prompts (env-var auth for app deploy)
  --agents-only          Deploy CDF agents only
  --app-only             Deploy Flows app only (test → build → apps deploy)
  --skip-tests           Skip npm test before app deploy
  --skip-build           Skip npm run build before app deploy
  --dry-run              Print commands without executing
  -h, --help             Show this help
`);
}

export function readAppJson() {
  const raw = readFileSync(path.join(ROOT, 'app.json'), 'utf8');
  return JSON.parse(raw);
}

/**
 * @param {'dev' | 'prod'} env
 */
export function readToolkitConfig(env) {
  const configPath = path.join(TOOLKIT_DIR, `config.${env}.yaml`);
  const yaml = readFileSync(configPath, 'utf8');
  const lines = yaml.split('\n');
  let inEnvironment = false;
  /** @type {{ name?: string, project?: string }} */
  const result = {};

  for (const line of lines) {
    if (line.startsWith('environment:')) {
      inEnvironment = true;
      continue;
    }

    if (inEnvironment && line.length > 0 && !line.startsWith(' ') && !line.startsWith('\t')) {
      inEnvironment = false;
    }

    if (!inEnvironment) continue;

    const nameMatch = line.match(/^\s+name:\s*(.+)\s*$/);
    if (nameMatch) result.name = nameMatch[1].trim();

    const projectMatch = line.match(/^\s+project:\s*(.+)\s*$/);
    if (projectMatch) result.project = projectMatch[1].trim();
  }

  if (!result.project) {
    throw new Error(`Could not read environment.project from ${configPath}`);
  }

  return result;
}

/**
 * @param {ReturnType<typeof readAppJson>} appJson
 * @param {{ deployment?: string, project?: string }} opts
 */
export function resolveDeployment(appJson, opts) {
  const deployments = appJson.deployments ?? [];
  if (deployments.length === 0) {
    throw new Error('No deployments[] entries found in app.json');
  }

  if (opts.deployment !== undefined) {
    const byIndex = deployments[Number(opts.deployment)];
    if (byIndex) return byIndex;

    const byProject = deployments.find((d) => d.project === opts.deployment);
    if (byProject) return byProject;

    throw new Error(
      `Deployment target "${opts.deployment}" not found in app.json (use index or project name)`,
    );
  }

  if (opts.project) {
    const byProject = deployments.find((d) => d.project === opts.project);
    if (byProject) return byProject;
    throw new Error(
      `No app.json deployment for toolkit project "${opts.project}". Add a matching deployments[] entry.`,
    );
  }

  return deployments[0];
}

export function commandExists(cmd) {
  try {
    const check = process.platform === 'win32' ? `where ${cmd}` : `which ${cmd}`;
    execSync(check, { stdio: 'pipe' });
    return true;
  } catch {
    return false;
  }
}

export function assertCommand(cmd, installHint) {
  if (!commandExists(cmd)) {
    throw new Error(
      `Required command "${cmd}" not found on PATH.\n${installHint}`,
    );
  }
}

/**
 * @param {string} cmd
 * @param {string} [cwd]
 * @param {{ dryRun?: boolean }} [opts]
 */
export function run(cmd, cwd = ROOT, opts = {}) {
  console.log(`\n▶ ${cmd}`);
  if (opts.dryRun) {
    console.log('  (dry-run — skipped)');
    return;
  }
  execSync(cmd, { cwd, stdio: 'inherit', env: process.env });
}
