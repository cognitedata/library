#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const DATA_MODELING = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../data_modeling"
);

function readTopLevel(file) {
  const text = fs.readFileSync(file, "utf8");
  const field = (name) => text.match(new RegExp(`^${name}:\\s*(\\S+)\\s*$`, "m"))?.[1];
  return { externalId: field("externalId"), version: field("version"), space: field("space") };
}

function viewFile(name) {
  return readTopLevel(path.join(DATA_MODELING, "views", name));
}

/** The `views:` entries of the data model: "space/externalId" -> version. */
function dataModelViews() {
  const text = fs.readFileSync(
    path.join(DATA_MODELING, "BlueprintAppDataModel.datamodel.yaml"),
    "utf8"
  );
  const views = new Map();
  const entry =
    /-\s+type:\s*view\s*\n\s+externalId:\s*(\S+)\s*\n\s+space:\s*(\S+)\s*\n\s+version:\s*(\S+)/g;
  for (const match of text.matchAll(entry)) {
    views.set(`${match[2]}/${match[1]}`, match[3]);
  }
  return views;
}

/** View files kept at an older version for earlier apps; the data model lists the newer one. */
const OLDER_VIEW_FILES = new Set(["BlueprintComment.view.yaml", "AppSettings.view.yaml"]);

// A deployed view version is immutable in effect: editing an older view file would change what
// the app versions that read it see. New fields live in a new version file next to it.
test("BlueprintComment.view.yaml stays version v3", () => {
  assert.deepEqual(viewFile("BlueprintComment.view.yaml"), {
    externalId: "BlueprintComment",
    version: "v3",
    space: "sp_blueprint_datamodel",
  });
});

test("BlueprintComment.v4.view.yaml is version v4", () => {
  assert.deepEqual(viewFile("BlueprintComment.v4.view.yaml"), {
    externalId: "BlueprintComment",
    version: "v4",
    space: "sp_blueprint_datamodel",
  });
});

test("AppSettings.view.yaml stays version v2", () => {
  assert.deepEqual(viewFile("AppSettings.view.yaml"), {
    externalId: "AppSettings",
    version: "v2",
    space: "sp_blueprint_datamodel",
  });
});

test("AppSettings.v3.view.yaml is version v3", () => {
  assert.deepEqual(viewFile("AppSettings.v3.view.yaml"), {
    externalId: "AppSettings",
    version: "v3",
    space: "sp_blueprint_datamodel",
  });
});

test("the data model is v10 and lists AppSettings v3, BlueprintComment v4 and BlueprintSheetCopy", () => {
  const text = fs.readFileSync(
    path.join(DATA_MODELING, "BlueprintAppDataModel.datamodel.yaml"),
    "utf8"
  );
  assert.match(text, /^version:\s*v10\s*$/m);
  const views = dataModelViews();
  assert.equal(views.get("sp_blueprint_datamodel/AppSettings"), "v3");
  assert.equal(views.get("sp_blueprint_datamodel/BlueprintComment"), "v4");
  assert.equal(views.get("sp_blueprint_datamodel/BlueprintSheetCopy"), "v1");
});

test("every custom view file is listed in the data model at its own version", () => {
  const views = dataModelViews();
  const listed = new Set();
  const viewFiles = fs
    .readdirSync(path.join(DATA_MODELING, "views"))
    .filter((name) => name.endsWith(".yaml") || name.endsWith(".yml"));
  for (const name of viewFiles) {
    const view = viewFile(name);
    const key = `${view.space}/${view.externalId}`;
    // Older versions kept for earlier apps (BlueprintComment v3, AppSettings v2) are not in the model.
    if (OLDER_VIEW_FILES.has(name)) continue;
    listed.add(key);
    assert.equal(views.get(key), view.version, `${name} is listed at ${views.get(key)}`);
  }
  assert.ok(listed.size > 10);
});
