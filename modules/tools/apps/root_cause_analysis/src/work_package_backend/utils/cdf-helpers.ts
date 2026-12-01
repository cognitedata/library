/**
 * CDF Helper Utilities
 * Type-safe utilities for working with CDF instances
 */

import { getViewKey } from '../config';
import type { ResourceInstance } from '../types';

import type { ViewRef } from '@/services/views';

function isCdfNode(value: unknown): value is {
  externalId: string;
  space: string;
  properties?: unknown;
} {
  return (
    typeof value === 'object' &&
    value !== null &&
    'externalId' in value &&
    typeof (value as { externalId: unknown }).externalId === 'string' &&
    'space' in value &&
    typeof (value as { space: unknown }).space === 'string'
  );
}

export function toCdfNode(value: unknown): {
  externalId: string;
  space: string;
  properties?: unknown;
} | null {
  if (isCdfNode(value)) return value;
  return null;
}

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

function getOptionalStringProp(
  props: Record<string, unknown>,
  key: string,
): string | undefined {
  const value = props[key];
  return typeof value === 'string' ? value : undefined;
}

export function mapNodeToResourceInstance(
  node: { externalId: string; space: string; properties?: unknown },
  viewId: ViewRef,
): ResourceInstance {
  const props = extractInstanceProperties(node, viewId);
  return {
    externalId: node.externalId,
    space: node.space,
    name: getOptionalStringProp(props, 'name'),
    description: getOptionalStringProp(props, 'description'),
    properties: props,
  };
}
