/**
 * CDF Helper Utilities
 * Type-safe utilities for working with CDF instances
 */

import { getViewKey } from '../config';

import type { ViewRef } from '@/services/views';

/**
 * Extract properties from a CDF instance node.
 * Handles both nested (properties[space][viewKey]) and flat (properties[viewKey]) structures.
 */
export function extractInstanceProperties(
  node: { properties?: unknown },
  viewId: ViewRef,
): Record<string, unknown> {
  const properties = node.properties;
  if (!properties || typeof properties !== 'object') return {};

  const propsObj = properties as Record<string, unknown>;
  const viewKey = getViewKey(viewId);

  const spaceProps = propsObj[viewId.space];
  if (spaceProps && typeof spaceProps === 'object') {
    const spacePropsObj = spaceProps as Record<string, unknown>;
    const props = spacePropsObj[viewKey];
    if (props && typeof props === 'object') {
      return props as Record<string, unknown>;
    }
  }

  const props = propsObj[viewKey];
  if (props && typeof props === 'object') {
    return props as Record<string, unknown>;
  }

  return {};
}
