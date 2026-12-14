#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, test } from "node:test";
import {
  assertAppDeployCredentials,
  buildToolkitEnv,
  loadDeployEnv,
  resolveAppDeployCredentials,
} from "./deploy-utils.mjs";

const tempDirs = [];

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "deploy-env-"));
  tempDirs.push(dir);
  return dir;
}

function unsetEnv(key) {
  delete process.env[key];
}

test("loadDeployEnv loads app then toolkit with toolkit-level overrides", () => {
  const repoRoot = makeTempDir();
  const appRoot = path.join(repoRoot, "app");
  const toolkitDir = path.join(appRoot, "toolkit");
  fs.mkdirSync(toolkitDir, { recursive: true });

  fs.writeFileSync(path.join(appRoot, ".env"), "IDP_CLIENT_ID=from-app\nSHARED=value-app\n");
  fs.writeFileSync(
    path.join(toolkitDir, ".env"),
    "IDP_CLIENT_ID=from-toolkit\nIDP_CLIENT_SECRET=secret\n"
  );

  unsetEnv("IDP_CLIENT_ID");
  unsetEnv("IDP_CLIENT_SECRET");
  unsetEnv("SHARED");

  const loaded = loadDeployEnv({
    candidates: [path.join(appRoot, ".env"), path.join(toolkitDir, ".env")],
  });

  assert.deepEqual(loaded, [path.join(appRoot, ".env"), path.join(toolkitDir, ".env")]);
  assert.equal(process.env.IDP_CLIENT_ID, "from-toolkit");
  assert.equal(process.env.IDP_CLIENT_SECRET, "secret");
  assert.equal(process.env.SHARED, "value-app");
});

test("loadDeployEnv ignores repo root by default", () => {
  const repoRoot = makeTempDir();
  const appRoot = path.join(repoRoot, "app");
  const toolkitDir = path.join(appRoot, "toolkit");
  fs.mkdirSync(toolkitDir, { recursive: true });

  fs.writeFileSync(
    path.join(repoRoot, ".env"),
    "IDP_SCOPES=stale-scope\nIDP_CLIENT_ID=from-repo\n"
  );
  fs.writeFileSync(path.join(toolkitDir, ".env"), "IDP_CLIENT_ID=from-toolkit\n");

  const prevRepoFlag = process.env.BLUEPRINT_LOAD_REPO_ENV;
  unsetEnv("BLUEPRINT_LOAD_REPO_ENV");
  unsetEnv("IDP_CLIENT_ID");
  unsetEnv("IDP_SCOPES");

  const loaded = loadDeployEnv({
    candidates: [path.join(appRoot, ".env"), path.join(toolkitDir, ".env")],
  });

  assert.deepEqual(loaded, [path.join(toolkitDir, ".env")]);
  assert.equal(process.env.IDP_CLIENT_ID, "from-toolkit");
  assert.equal(process.env.IDP_SCOPES, undefined);

  if (prevRepoFlag === undefined) {
    unsetEnv("BLUEPRINT_LOAD_REPO_ENV");
  } else {
    process.env.BLUEPRINT_LOAD_REPO_ENV = prevRepoFlag;
  }
});

test("loadDeployEnv skips missing files", () => {
  const repoRoot = makeTempDir();
  const appRoot = path.join(repoRoot, "app");
  fs.mkdirSync(appRoot, { recursive: true });

  fs.writeFileSync(path.join(appRoot, ".env"), "IDP_CLIENT_ID=from-app\n");

  unsetEnv("IDP_CLIENT_ID");

  const loaded = loadDeployEnv({
    candidates: [path.join(repoRoot, ".env"), path.join(appRoot, ".env")],
  });

  assert.deepEqual(loaded, [path.join(appRoot, ".env")]);
  assert.equal(process.env.IDP_CLIENT_ID, "from-app");
});

test("buildToolkitEnv sets deployment and auth defaults", () => {
  const prev = {
    LOGIN_FLOW: process.env.LOGIN_FLOW,
    PROVIDER: process.env.PROVIDER,
    CDF_PROJECT: process.env.CDF_PROJECT,
    CDF_CLUSTER: process.env.CDF_CLUSTER,
    CDF_URL: process.env.CDF_URL,
  };

  unsetEnv("LOGIN_FLOW");
  unsetEnv("PROVIDER");

  const env = buildToolkitEnv({
    project: "gayatri",
    cluster: "az-eastus-1",
    baseUrl: "https://az-eastus-1.cognitedata.com",
  });

  assert.equal(env.CDF_PROJECT, "gayatri");
  assert.equal(env.CDF_CLUSTER, "az-eastus-1");
  assert.equal(env.CDF_URL, "https://az-eastus-1.cognitedata.com");
  assert.equal(env.LOGIN_FLOW, "client_credentials");
  assert.equal(env.PROVIDER, "entra_id");
  assert.equal(env.IDP_SCOPES, "https://az-eastus-1.cognitedata.com/.default");

  for (const [key, value] of Object.entries(prev)) {
    if (value === undefined) {
      delete process.env[key];
    } else {
      process.env[key] = value;
    }
  }
});

test("resolveAppDeployCredentials falls back to toolkit env vars", () => {
  const prev = {
    DEPLOY_CLIENT_ID: process.env.DEPLOY_CLIENT_ID,
    IDP_CLIENT_ID: process.env.IDP_CLIENT_ID,
    IDP_CLIENT_SECRET: process.env.IDP_CLIENT_SECRET,
    IDP_TENANT_ID: process.env.IDP_TENANT_ID,
    PROVIDER: process.env.PROVIDER,
  };

  process.env.IDP_CLIENT_ID = "client-from-env";
  process.env.IDP_CLIENT_SECRET = "secret-from-env";
  process.env.IDP_TENANT_ID = "tenant-from-env";
  process.env.PROVIDER = "entra_id";

  const resolved = resolveAppDeployCredentials({
    org: "cog-americas",
    project: "gayatri",
    baseUrl: "https://az-eastus-1.cognitedata.com",
    cluster: "az-eastus-1",
    deployClientId: "${IDP_CLIENT_ID}",
    deploySecretName: "IDP_CLIENT_SECRET",
    tenantId: "${IDP_TENANT_ID}",
    idpType: "${PROVIDER}",
  });

  assert.equal(resolved.deployClientId, "client-from-env");
  assert.equal(resolved.deploySecretName, "IDP_CLIENT_SECRET");
  assert.equal(resolved.tenantId, "tenant-from-env");
  assert.equal(resolved.idpType, "entra_id");

  for (const [key, value] of Object.entries(prev)) {
    if (value === undefined) {
      delete process.env[key];
    } else {
      process.env[key] = value;
    }
  }
});

test("assertAppDeployCredentials passes when toolkit env vars are set", () => {
  const prev = {
    IDP_CLIENT_ID: process.env.IDP_CLIENT_ID,
    IDP_CLIENT_SECRET: process.env.IDP_CLIENT_SECRET,
    IDP_TENANT_ID: process.env.IDP_TENANT_ID,
    PROVIDER: process.env.PROVIDER,
  };

  process.env.IDP_CLIENT_ID = "client-from-env";
  process.env.IDP_CLIENT_SECRET = "secret-from-env";
  process.env.IDP_TENANT_ID = "tenant-from-env";
  process.env.PROVIDER = "entra_id";

  assert.doesNotThrow(() =>
    assertAppDeployCredentials(
      resolveAppDeployCredentials({
        org: "cog-americas",
        project: "gayatri",
        baseUrl: "https://az-eastus-1.cognitedata.com",
        cluster: "az-eastus-1",
      })
    )
  );

  for (const [key, value] of Object.entries(prev)) {
    if (value === undefined) {
      delete process.env[key];
    } else {
      process.env[key] = value;
    }
  }
});
