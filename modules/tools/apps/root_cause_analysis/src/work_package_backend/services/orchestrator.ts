/**
 * Work Package Orchestrator
 * End-to-end pipeline that composes all services to generate a complete work package.
 */

import type { CogniteClient } from '@cognite/sdk';

import { DEFAULT_CANVAS_CONFIG } from '../config';
import type {
  CanvasConfig,
  DirectWorkPackageInput,
  DirectWorkPackageResult,
  ResourceInstance,
} from '../types';
import { cdfApiFetch, parseJsonResponse } from '../utils/api-helpers';

import {
  createCanvasFromResources,
  extractClusterFromUrl,
  generateCanvasLink,
  validateCanvasCreation,
} from './canvas-builder';
import { getAllAssetResources } from './resources';

/**
 * Generate a work package by placing all asset resources on a blank canvas.
 * No template selection or AI resource picking - all resources are placed directly.
 *
 * Pipeline steps:
 * 1. Resolve asset details
 * 2. Fetch all asset resources (files, time series)
 * 3. Create a blank canvas with all resources in a grid layout
 * 4. Validate
 * 5. Generate link
 */
export async function generateWorkPackageDirect(
  client: CogniteClient,
  project: string,
  input: DirectWorkPackageInput,
  config: CanvasConfig = DEFAULT_CANVAS_CONFIG,
): Promise<DirectWorkPackageResult> {
  const {
    assetExternalId,
    assetSpace,
    canvasName,
    existingCanvasId,
    onProgress,
  } = input;

  const progress = (step: string, message: string) => {
    onProgress?.(step, message);
  };

  progress('asset', `Using asset: ${assetExternalId}`);
  const asset = { assetExternalId, space: assetSpace };

  let resources: Record<string, ResourceInstance[]>;

  if (input.resources) {
    resources = input.resources;
    const resourceSummary = Object.entries(resources)
      .map(([type, items]) => `${type}: ${items.length}`)
      .join(', ');
    progress('resources', `Using pre-fetched resources (${resourceSummary})`);
  } else {
    progress('resources', 'Fetching asset resources...');
    resources = await getAllAssetResources(client, assetExternalId, assetSpace);
    const resourceSummary = Object.entries(resources)
      .map(([type, items]) => `${type}: ${items.length}`)
      .join(', ');
    progress('resources', `Loaded resources (${resourceSummary})`);
  }

  const totalResources = Object.values(resources).reduce(
    (sum, arr) => sum + arr.length,
    0,
  );

  let canvasId: string;

  if (existingCanvasId) {
    progress('canvas', `Updating existing canvas: ${existingCanvasId}...`);
    canvasId = existingCanvasId;
    // For now, create a new canvas (update requires cleanup)
    canvasId = await createCanvasFromResources(
      client,
      config,
      canvasName,
      resources,
      asset,
    );
  } else {
    progress(
      'canvas',
      `Creating blank canvas: "${canvasName}" with ${totalResources} resources...`,
    );
    canvasId = await createCanvasFromResources(
      client,
      config,
      canvasName,
      resources,
      asset,
    );
  }
  progress('canvas', `Canvas ready: ${canvasId}`);

  progress('validation', 'Validating canvas...');
  const expectedCount = totalResources + 1; // +1 for the asset node
  const validation = await validateCanvasCreation(
    client,
    config,
    canvasId,
    expectedCount,
  );
  progress(
    'validation',
    validation.success
      ? 'Validation passed'
      : `Validation warnings: ${validation.errors.join('; ')}`,
  );

  let cluster: string;
  try {
    cluster = extractClusterFromUrl(client.getBaseUrl());
  } catch {
    cluster = 'westeurope-1';
  }

  let organization = 'cognite';
  try {
    const projectUrl = `${client.getBaseUrl()}/api/v1/projects/${project}`;
    const response = await cdfApiFetch(client, projectUrl, { method: 'GET' });
    if (response.ok) {
      const data = await parseJsonResponse<{ organization?: string }>(response);
      organization = data.organization || organization;
    }
  } catch {
    // Use default organization
  }

  const canvasLink = generateCanvasLink(
    canvasId,
    project,
    cluster,
    organization,
  );
  progress('done', `Work package ready: ${canvasLink}`);

  return {
    canvasId,
    canvasLink,
    validation,
    isUpdate: !!existingCanvasId,
    asset,
    resources,
    totalItemsPlaced: totalResources + 1,
  };
}
