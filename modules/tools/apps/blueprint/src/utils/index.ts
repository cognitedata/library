/**
 * Shared utilities for CDF operations
 *
 * This module exports all shared utilities following patterns from
 * the learning folder documentation.
 *
 * @example
 * ```typescript
 * import { createCDFQueryHook, CACHE_STALE_TIME } from '../utils';
 * import { fetchAndUnwrapInstances, ViewReference } from '../utils';
 * import { CDF_API_VERSION, getClientConfig } from '../utils';
 * ```
 */

// React utilities
export {
  CACHE_STALE_TIME,
  useSDK,
  createCDFQueryHook,
  type CDFQueryHookConfig,
  type CDFQueryHookOptions,
} from "./react";

// CDF instance utilities
export {
  extractStringProperty,
  extractNumberProperty,
  extractBooleanProperty,
  extractInstanceProps,
  fetchInstancesFromView,
  fetchAndUnwrapInstances,
  paginateInstancesList,
  createEqualsFilter,
  createInFilter,
  createRangeFilter,
  createAndFilter,
  createOrFilter,
  type ViewReference,
  type FetchInstancesOptions,
  type InstancesListPage,
  type CDFNode,
} from "./cdf";

// API utilities
export {
  CDF_API_VERSION,
  DEFAULT_CDF_BASE_URL,
  MAX_MESSAGES_PER_TURN,
  getClientConfig,
  getAgentAPIBaseUrl,
  buildAgentChatUrl,
  createCDFHeaders,
  createAuthorizedHeaders,
  parseSSELine,
  parseSSEStream,
  handleAPIResponse,
  CDFAPIError,
  type ClientConfig,
  type SSEEvent,
} from "./api";

// Time series utilities
export {
  fetchTimeSeriesDatapoints,
  fetchAggregatedDatapoints,
  formatTimestamp,
  formatValue,
  type TimeSeriesDataPoint,
  type AggregatedDataPoint,
  type FetchTimeSeriesOptions,
  type LatestTimeSeriesValue,
} from "./timeseries";

// UI utilities
export { cn, slugToPascalCase, getPortalContainer, getTooltipContainer } from "./ui";
