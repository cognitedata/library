#!/usr/bin/env node
import { CogniteClient } from "@cognite/sdk";

import { clusterFromBaseUrl } from "./deploy-utils.mjs";

/**
 * Load secrets from DEPLOYMENT_SECRETS environment variable (JSON).
 * @returns {Record<string, string>}
 */
function loadSecretsFromEnv() {
  const secretsJson = process.env.DEPLOYMENT_SECRETS;
  if (!secretsJson) {
    return {};
  }

  try {
    const secrets = JSON.parse(secretsJson);
    /** @type {Record<string, string>} */
    const normalizedSecrets = {};

    for (const [key, value] of Object.entries(secrets)) {
      if (typeof value === "string") {
        const normalizedKey = key.toLowerCase().replace(/_/g, "-");
        normalizedSecrets[normalizedKey] = value;
      }
    }

    return normalizedSecrets;
  } catch (error) {
    console.error("Error parsing DEPLOYMENT_SECRETS:", error);
    return {};
  }
}

/**
 * @param {string} secretEnvVarName
 * @returns {string}
 */
function getSecretFromEnv(secretEnvVarName) {
  let deploySecret = process.env.DEPLOYMENT_SECRET?.trim();

  if (!deploySecret) {
    const secrets = loadSecretsFromEnv();
    deploySecret = secrets[secretEnvVarName];
  }

  if (!deploySecret) {
    deploySecret = process.env[secretEnvVarName]?.trim();
  }

  if (!deploySecret) {
    throw new Error(`Secret not found in environment: ${secretEnvVarName}`);
  }

  return deploySecret;
}

/**
 * @param {string} clientId
 * @param {string} clientSecret
 * @returns {Promise<string>}
 */
async function getTokenCdf(clientId, clientSecret) {
  const header = `Basic ${Buffer.from(`${clientId}:${clientSecret}`).toString("base64")}`;
  const response = await fetch("https://auth.cognite.com/oauth2/token", {
    method: "POST",
    headers: {
      Authorization: header,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({ grant_type: "client_credentials" }),
  });

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(
      `Failed to get token from CDF: ${response.status} ${response.statusText}\n${errorText}`
    );
  }

  const data = await response.json();
  if (!data.access_token) {
    throw new Error("No access token returned from CDF authentication");
  }

  return data.access_token;
}

/**
 * @param {string} clientId
 * @param {string} clientSecret
 * @param {string} tenantId
 * @param {string} baseUrl
 * @returns {Promise<string>}
 */
async function getTokenEntra(clientId, clientSecret, tenantId, baseUrl) {
  if (!baseUrl) {
    throw new Error(
      "Entra ID authentication requires 'baseUrl' to be set in deployment configuration"
    );
  }

  const cluster = clusterFromBaseUrl(baseUrl);
  if (!cluster) {
    throw new Error(
      `Entra ID authentication requires 'baseUrl' to be a valid CDF cluster URL (e.g., https://cluster.cognitedata.com), got: ${baseUrl}`
    );
  }

  const tokenUrl = `https://login.microsoftonline.com/${tenantId}/oauth2/v2.0/token`;
  const scope = `https://${cluster}.cognitedata.com/.default`;

  const response = await fetch(tokenUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({
      client_id: clientId,
      client_secret: clientSecret,
      scope,
      grant_type: "client_credentials",
    }),
  });

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(
      `Failed to get token from Entra ID: ${response.status} ${response.statusText}\n${errorText}`
    );
  }

  const data = await response.json();
  if (!data.access_token) {
    throw new Error("No access token returned from Entra ID authentication");
  }

  return data.access_token;
}

/**
 * @param {import("./deploy-utils.mjs").AppDeployment & {
 *   deployClientId: string,
 *   deploySecretName: string,
 * }} deployment
 * @returns {Promise<string>}
 */
export async function getDeployAccessToken(deployment) {
  const { deployClientId, deploySecretName, idpType = "cdf", tenantId, baseUrl } = deployment;

  const deploySecret = getSecretFromEnv(deploySecretName);

  if (idpType === "entra_id") {
    if (!tenantId) {
      throw new Error("Entra ID authentication requires 'tenantId' in deployment configuration");
    }
    return getTokenEntra(deployClientId, deploySecret, tenantId, baseUrl);
  }

  return getTokenCdf(deployClientId, deploySecret);
}

/**
 * @param {import("./deploy-utils.mjs").AppDeployment & {
 *   deployClientId: string,
 *   deploySecretName: string,
 * }} deployment
 * @param {string} folder
 * @returns {Promise<import("@cognite/sdk").CogniteClient>}
 */
export async function createDeploySdk(deployment, folder) {
  const token = await getDeployAccessToken(deployment);
  const sdk = new CogniteClient({
    appId: folder,
    project: deployment.project,
    baseUrl: deployment.baseUrl,
    oidcTokenProvider: async () => token,
  });

  await sdk.authenticate();
  return sdk;
}
