#!/usr/bin/env node
import assert from "node:assert/strict";
import { test } from "node:test";

import { DEFAULT_APP_IDENTITY, appIdentity, appJsonForProject } from "./app-identity.mjs";
import { readAppJson } from "./deploy-utils.mjs";

const PLANT = { name: "Plant app", externalId: "plant-app", description: "Plant app" };

/** A base app.json with one project that names the app its own way. */
const fixture = () => ({
  ...DEFAULT_APP_IDENTITY,
  versionTag: "9.9.9",
  deployments: [
    { org: "acme", project: "acme-dev" },
    { org: "acme", project: "acme-prod" },
  ],
  projectOverrides: { "acme-dev": { ...PLANT, accessControl: {} } },
});

test("the app is Blueprint unless a project sets its own name", () => {
  assert.deepEqual(appIdentity(readAppJson(), "some-other-project"), DEFAULT_APP_IDENTITY);
  assert.deepEqual(appIdentity(fixture(), "acme-prod"), DEFAULT_APP_IDENTITY);
  assert.deepEqual(appIdentity(fixture(), "acme-dev"), PLANT);
  assert.deepEqual(DEFAULT_APP_IDENTITY, {
    name: "Blueprint",
    externalId: "blueprint",
    description: "Blueprint application",
  });
});

test("every project override in app.json that names the app resolves to it", () => {
  const appJson = readAppJson();
  for (const [project, override] of Object.entries(appJson.projectOverrides ?? {})) {
    const identity = appIdentity(appJson, project);
    for (const key of ["name", "externalId", "description"]) {
      if (typeof override[key] === "string") assert.equal(identity[key], override[key], project);
    }
  }
});

test("an override with only a name keeps the base id", () => {
  const json = { ...DEFAULT_APP_IDENTITY, projectOverrides: { p: { name: "Plant view" } } };
  assert.deepEqual(appIdentity(json, "p"), { ...DEFAULT_APP_IDENTITY, name: "Plant view" });
});

test("the CLI's app.json for a project carries its identity and keeps everything else", () => {
  const appJson = fixture();
  const forPlant = appJsonForProject(appJson, "acme-dev");
  assert.equal(forPlant.name, "Plant app");
  assert.equal(forPlant.externalId, "plant-app");
  assert.deepEqual(forPlant.deployments, appJson.deployments);
  assert.equal(forPlant.versionTag, appJson.versionTag);
  assert.equal(appJsonForProject(appJson, "acme-prod").externalId, "blueprint");
});
