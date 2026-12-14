#!/usr/bin/env node
import assert from "node:assert/strict";
import { test } from "node:test";

import { appIdentity } from "./app-identity.mjs";
import { readAppJson } from "./deploy-utils.mjs";
import { fusionDevUrl, fusionDevUrls, openUrlCommand } from "./fusion-dev-url.mjs";

test("builds the SDK's development URL with the given app id", () => {
  assert.equal(
    fusionDevUrl(
      { org: "acme", project: "acme-dev", baseUrl: "https://az-eastus-1.cognitedata.com" },
      "plant-app",
      3002
    ),
    "https://acme.fusion.cognite.com/acme-dev/custom-apps/development/plant-app/3002?cluster=az-eastus-1.cognitedata.com&workspace=flows&probe=true"
  );
  assert.equal(fusionDevUrl({ org: "acme" }, "x", 1), undefined);
});

test("each listed project opens under its own app id; any other project under blueprint", () => {
  const appJson = {
    externalId: "blueprint",
    deployments: [
      { org: "acme", project: "acme-dev", baseUrl: "https://api.cognitedata.com" },
      { org: "acme", project: "acme-prod", baseUrl: "https://api.cognitedata.com" },
    ],
    projectOverrides: { "acme-dev": { externalId: "plant-app" } },
  };
  const { listed, other } = fusionDevUrls(appJson, 3002);
  assert.deepEqual(
    listed.map(({ project, url }) => [project, url.split("?")[0]]),
    [
      [
        "acme-dev",
        "https://acme.fusion.cognite.com/acme-dev/custom-apps/development/plant-app/3002",
      ],
      [
        "acme-prod",
        "https://acme.fusion.cognite.com/acme-prod/custom-apps/development/blueprint/3002",
      ],
    ]
  );
  assert.match(other, /\/custom-apps\/development\/blueprint\/3002\?/);
});

test("lists a URL for every deployment in app.json, with that project's app id", () => {
  const appJson = readAppJson();
  const { listed } = fusionDevUrls(appJson, 3002);
  assert.equal(listed.length, appJson.deployments.length);
  for (const { project, url } of listed) {
    const id = appIdentity(appJson, project).externalId;
    assert.ok(url.includes(`/custom-apps/development/${id}/3002?`), url);
  }
});

test("opens the browser the way the SDK does", () => {
  assert.deepEqual(openUrlCommand("u", "darwin"), { command: "open", args: ["u"] });
  assert.deepEqual(openUrlCommand("u", "linux"), { command: "xdg-open", args: ["u"] });
});
