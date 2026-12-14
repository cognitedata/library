#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";

import {
  APP_CLI_COMMANDS,
  DEPLOY_SHORTHAND,
  parseAppCliArgs,
  pinDeploymentTarget,
  removeStage,
  runAppCli,
  stageAppFolder,
  withRepoBuild,
} from "./app-cli.mjs";

const deployments = [
  { org: "acme", project: "acme-dev" },
  { org: "acme", project: "acme-prod" },
];

/** A throwaway app folder: app.json, dist/, manifest.json, package files. */
function fakeApp() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "app-cli-test-"));
  fs.writeFileSync(
    path.join(root, "app.json"),
    JSON.stringify({
      name: "Blueprint",
      externalId: "blueprint",
      description: "Blueprint application",
      deployments,
      projectOverrides: {
        "acme-dev": { name: "Plant app", externalId: "plant-app", description: "Plant app" },
      },
    })
  );
  fs.mkdirSync(path.join(root, "dist"));
  fs.writeFileSync(path.join(root, "dist", "index.html"), "<html></html>");
  for (const file of ["manifest.json", "package.json", "package-lock.json"]) {
    fs.writeFileSync(path.join(root, file), "{}");
  }
  return root;
}

test("parses the project, a dry run and the CLI args; deploy stands for apps deploy --interactive", () => {
  assert.deepEqual(parseAppCliArgs(["--project", "p", "--", "apps", "status"]), {
    project: "p",
    dryRun: false,
    cliArgs: ["apps", "status"],
  });
  assert.deepEqual(parseAppCliArgs(["deploy", "--project", "a", "--project", "b"]), {
    project: "b",
    dryRun: false,
    cliArgs: [...DEPLOY_SHORTHAND],
  });
  assert.throws(() => parseAppCliArgs(["--", "apps", "status"]), /--project/);
  assert.throws(() => parseAppCliArgs(["--project", "p", "--", "apps", "build"]), /Expected/);
  assert.deepEqual(APP_CLI_COMMANDS, [
    "deploy",
    "sign",
    "publish",
    "activate",
    "status",
    "metadata",
    "submit",
  ]);
});

test("sets -d to the project, and refuses a target that names another project", () => {
  assert.deepEqual(pinDeploymentTarget(["apps", "status"], "acme-prod", deployments), [
    "apps",
    "status",
    "-d",
    "acme-prod",
  ]);
  const own = ["apps", "status", "-d", "acme/acme-prod"];
  assert.deepEqual(pinDeploymentTarget(own, "acme-prod", deployments), own);
  assert.deepEqual(pinDeploymentTarget(["apps", "status", "-d", "1"], "acme-prod", deployments), [
    "apps",
    "status",
    "-d",
    "1",
  ]);
  assert.throws(
    () => pinDeploymentTarget(["apps", "status", "-d", "acme-dev"], "acme-prod", deployments),
    /not project acme-prod/
  );
  assert.throws(
    () => pinDeploymentTarget(["apps", "status", "--deployment=0"], "acme-prod", deployments),
    /not project acme-prod/
  );
  assert.throws(
    () => pinDeploymentTarget(["apps", "status", "--project", "x"], "acme-prod", deployments),
    /does not match/
  );
  assert.throws(
    () => pinDeploymentTarget(["apps", "status"], "unlisted", deployments),
    /no deployment/
  );
});

test("stages the project's app.json and links everything else to the repo", () => {
  const root = fakeApp();
  const before = fs.readFileSync(path.join(root, "app.json"));
  const stage = stageAppFolder(root, "acme-dev");
  try {
    const staged = JSON.parse(fs.readFileSync(path.join(stage, "app.json"), "utf8"));
    assert.equal(staged.name, "Plant app");
    assert.equal(staged.externalId, "plant-app");
    assert.deepEqual(staged.deployments, deployments);
    assert.equal(fs.lstatSync(path.join(stage, "app.json")).isSymbolicLink(), false);
    for (const entry of [
      "dist",
      "manifest.json",
      "package.json",
      "package-lock.json",
      ".cognite-bundles",
    ]) {
      assert.equal(fs.readlinkSync(path.join(stage, entry)), path.join(root, entry), entry);
    }
    // What the CLI zips reads through the links: the same bytes as in the repo.
    assert.equal(fs.readFileSync(path.join(stage, "dist", "index.html"), "utf8"), "<html></html>");
    // A bundle written in the staging folder lands in the repo.
    fs.writeFileSync(path.join(stage, ".cognite-bundles", "b.zip"), "zip");
    assert.equal(fs.readFileSync(path.join(root, ".cognite-bundles", "b.zip"), "utf8"), "zip");
  } finally {
    removeStage(stage);
  }
  assert.equal(fs.existsSync(stage), false);
  assert.ok(
    fs.existsSync(path.join(root, "dist", "index.html")),
    "removing the stage keeps the repo"
  );
  assert.deepEqual(fs.readFileSync(path.join(root, "app.json")), before);
});

test("runs the CLI in the staging folder with the target pinned, and cleans up", () => {
  const root = fakeApp();
  /** @type {{ cmd: string, args: string[], cwd: string, appJson: any }[]} */
  const calls = [];
  const status = runAppCli({
    root,
    project: "acme-dev",
    cliArgs: ["apps", "status"],
    log: () => {},
    spawn: (cmd, args, options) => {
      const appJson = JSON.parse(fs.readFileSync(path.join(options.cwd, "app.json"), "utf8"));
      calls.push({ cmd, args, cwd: options.cwd, appJson });
      return { status: 0 };
    },
  });
  assert.equal(status, 0);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].cmd, "npx");
  assert.deepEqual(calls[0].args.slice(1), ["apps", "status", "-d", "acme-dev"]);
  assert.equal(calls[0].appJson.externalId, "plant-app");
  assert.notEqual(calls[0].cwd, root);
  assert.equal(fs.existsSync(calls[0].cwd), false);
});

test("a dry run starts nothing", () => {
  let spawned = false;
  const lines = [];
  runAppCli({
    root: fakeApp(),
    project: "acme-dev",
    cliArgs: ["apps", "deploy"],
    dryRun: true,
    log: (line) => lines.push(line),
    spawn: () => {
      spawned = true;
      return { status: 0 };
    },
  });
  assert.equal(spawned, false);
  assert.match(lines.join("\n"), /"Plant app" \(plant-app\)/);
});

test("deploy builds in the repo, then runs the CLI with --skip-build in the staging folder", () => {
  const root = fakeApp();
  const calls = [];
  const status = runAppCli({
    root,
    project: "acme-dev",
    cliArgs: ["apps", "deploy", "--auth-method", "session"],
    log: () => {},
    spawn: (cmd, args, options) => {
      calls.push({ cmd, args, cwd: options.cwd });
      return { status: 0 };
    },
  });
  assert.equal(status, 0);
  assert.deepEqual(calls[0], { cmd: "npm", args: ["run", "build"], cwd: root });
  assert.equal(calls[1].cmd, "npx");
  assert.deepEqual(calls[1].args.slice(1), [
    "apps",
    "deploy",
    "--auth-method",
    "session",
    "-d",
    "acme-dev",
    "--skip-build",
  ]);
  assert.notEqual(calls[1].cwd, root);
});

test("a failed build stops before the CLI runs", () => {
  const calls = [];
  const status = runAppCli({
    root: fakeApp(),
    project: "acme-dev",
    cliArgs: ["apps", "deploy"],
    log: () => {},
    spawn: (cmd) => {
      calls.push(cmd);
      return { status: 2 };
    },
  });
  assert.equal(status, 2);
  assert.deepEqual(calls, ["npm"]);
});

test("only deploy builds, and an explicit --skip-build is kept as is", () => {
  assert.deepEqual(withRepoBuild(["apps", "status"]), {
    args: ["apps", "status"],
    buildInRepo: false,
  });
  assert.deepEqual(withRepoBuild(["apps", "deploy", "--skip-build"]), {
    args: ["apps", "deploy", "--skip-build"],
    buildInRepo: false,
  });
  assert.deepEqual(withRepoBuild(["apps", "deploy", "--interactive"]), {
    args: ["apps", "deploy", "--interactive", "--skip-build"],
    buildInRepo: true,
  });
});
