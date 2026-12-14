#!/usr/bin/env node
import fs from "node:fs";
import path from "node:path";

// archiver 8 has no default export (no `archiver("zip")` factory); the zip writer is the named `ZipArchive` class.
import { ZipArchive } from "archiver";

import { createDeploySdk } from "./deploy-auth.mjs";
import { formatHttpErrorBody, formatUnknownError } from "./http-api-error.mjs";

/**
 * @param {string} distDir
 * @param {string} outputPath
 * @param {boolean} [verbose]
 * @returns {Promise<string>}
 */
export async function createAppZip(distDir, outputPath, verbose = false) {
  if (!fs.existsSync(distDir)) {
    throw new Error(`Build directory "${distDir}" not found. Run build first.`);
  }

  console.log("📦 Packaging application...");

  return new Promise((resolve, reject) => {
    const output = fs.createWriteStream(outputPath);
    const archive = new ZipArchive({
      zlib: { level: 9 },
    });

    output.on("close", () => {
      const sizeMB = (archive.pointer() / 1024 / 1024).toFixed(2);
      console.log(`✅ App packaged: ${outputPath} (${sizeMB} MB)`);
      resolve(outputPath);
    });

    archive.on("error", (error) => {
      reject(new Error(`Failed to create zip: ${error.message}`));
    });

    if (verbose) {
      archive.on("entry", (entry) => {
        console.log(`  📄 ${entry.name}`);
      });
    }

    archive.pipe(output);
    archive.directory(distDir, false);
    archive.finalize();
  });
}

/**
 * @param {import("@cognite/sdk").CogniteClient} client
 * @returns {string}
 */
function appsBasePath(client) {
  return `/api/v1/projects/${encodeURIComponent(client.project)}/apphosting/apps`;
}

/**
 * @param {import("@cognite/sdk").CogniteClient} client
 * @param {string} externalId
 * @param {string} name
 * @param {string} description
 */
async function ensureApp(client, externalId, name, description) {
  console.log("🔍 Ensuring app exists...");

  try {
    await client.post(appsBasePath(client), {
      data: { items: [{ externalId, name, description }] },
    });
    console.log(`✅ App '${externalId}' created`);
  } catch (error) {
    if (error instanceof Error && "status" in error && error.status === 409) {
      console.log(`✅ App '${externalId}' already exists`);
      return;
    }
    throw error;
  }
}

/**
 * @param {import("@cognite/sdk").CogniteClient} client
 * @param {string} appExternalId
 * @param {string} version
 * @param {string} zipPath
 * @param {string} [entryPath]
 * @returns {Promise<"uploaded" | "exists">}
 */
async function uploadVersion(client, appExternalId, version, zipPath, entryPath = "index.html") {
  console.log(`📤 Uploading version ${version}...`);

  const fileBuffer = fs.readFileSync(zipPath);
  const fileName = path.basename(zipPath);

  const formData = new FormData();
  formData.append("file", new Blob([fileBuffer]), fileName);
  formData.append("version", version);
  formData.append("entryPath", entryPath);

  const encodedAppExternalId = encodeURIComponent(appExternalId);
  const uploadPath = `${appsBasePath(client)}/${encodedAppExternalId}/versions`;
  const token = await client.authenticate();
  const url = `${client.getBaseUrl()}${uploadPath}`;

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 5 * 60 * 1000);

  /** @type {Response} */
  let response;
  try {
    response = await fetch(url, {
      method: "POST",
      headers: { Authorization: `Bearer ${token}` },
      body: formData,
      signal: controller.signal,
    });
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") {
      throw new Error("Upload timed out after 5 minutes");
    }
    throw error;
  } finally {
    clearTimeout(timeout);
  }

  if (response.status === 409) {
    const body = await response.text();
    const detail = formatHttpErrorBody(body, response.status);
    console.log(`✅ Version '${version}' already exists — skipping upload (${detail})`);
    return "exists";
  }

  if (!response.ok) {
    const body = await response.text();
    const message = formatHttpErrorBody(body, response.status);
    throw new Error(`Upload failed: ${response.status} — ${message}`);
  }

  console.log(`✅ Version ${version} uploaded`);
  return "uploaded";
}

/**
 * @param {import("@cognite/sdk").CogniteClient} client
 * @param {string} appExternalId
 * @param {string} version
 */
async function publishAndActivate(client, appExternalId, version) {
  console.log(`🚀 Publishing and activating version ${version}...`);

  const encodedAppExternalId = encodeURIComponent(appExternalId);
  const url = `${appsBasePath(client)}/${encodedAppExternalId}/versions/update`;

  try {
    await client.post(url, {
      data: {
        items: [
          {
            version,
            update: {
              lifecycleState: { set: "PUBLISHED" },
              alias: { set: "ACTIVE" },
            },
          },
        ],
      },
    });
  } catch (error) {
    const message = formatUnknownError(error);
    throw new Error(`Publish failed: ${message}`);
  }

  console.log(`✅ Version ${version} is now PUBLISHED and ACTIVE`);
}

/**
 * @param {import("./deploy-utils.mjs").AppDeployment} deployment
 * @param {{
 *   externalId: string,
 *   name: string,
 *   description: string,
 *   versionTag: string,
 * }} app
 * @param {string} folder
 * @param {string} zipFilename
 */
async function deployViaAppHosting(deployment, app, folder, zipFilename) {
  const sdk = await createDeploySdk(deployment, folder);
  const { externalId, name, description, versionTag } = app;

  console.log("\n🚀 Deploying application via App Hosting API...\n");

  await ensureApp(sdk, externalId, name, description);
  await uploadVersion(sdk, externalId, versionTag, zipFilename);

  if (deployment.published) {
    await publishAndActivate(sdk, externalId, versionTag);
  }

  console.log("\n✅ Deployment successful!");
}

/**
 * @param {import("./deploy-utils.mjs").AppDeployment} deployment
 * @param {{
 *   externalId: string,
 *   name: string,
 *   description: string,
 *   versionTag: string,
 *   infra?: string,
 * }} app
 * @param {string} folder
 */
export async function deployApp(deployment, app, folder) {
  if (app.infra !== "appsApi") {
    throw new Error(
      `Unsupported infra "${app.infra ?? "default"}". Only "appsApi" (App Hosting API) is supported.`
    );
  }

  const zipFilename = path.join(folder, "app.zip");

  try {
    await createAppZip(path.join(folder, "dist"), zipFilename, true);
    await deployViaAppHosting(deployment, app, folder, zipFilename);
  } catch (error) {
    const message = formatUnknownError(error);
    throw new Error(`Deployment failed: ${message}`, { cause: error });
  } finally {
    try {
      fs.unlinkSync(zipFilename);
    } catch {
      // Ignore cleanup errors
    }
  }
}
