import { evaluateRuleExpression } from "./compileRuleExpression";
import type { DmsInstance } from "./relation-query";
import { rewriteFilterConditionForPropertyKeys } from "./relation-rule-parse";

export type AggregationFunction = "COUNT" | "ANY" | "ALL" | "NONE" | "MIN" | "MAX";

export interface AggregationConfig {
  function: AggregationFunction;
  property?: string; // Required for MIN/MAX
  condition?: string; // Optional filter expression for ANY/ALL
}

export interface AggregationResult {
  values: Record<string, number | boolean>;
  errors?: string[];
}

/**
 * Extract a property value from a DMS instance, handling nested properties and type coercion.
 * Returns undefined if the property doesn't exist.
 */
function extractProperty(instance: DmsInstance, property: string): unknown {
  const props = instance.properties || {};
  const value = props[property];
  return value !== null && value !== undefined ? value : undefined;
}

/**
 * Evaluate a filter condition on an instance's properties.
 * Returns true if the condition matches, false if it doesn't or there's an error.
 */
function evaluateInstanceFilter(instance: DmsInstance, condition: string): boolean {
  if (!condition || !condition.trim()) {
    return true; // No filter = all pass
  }

  const props = instance.properties || {};
  const propertyKeys = Object.keys(props);
  const resolvedCondition = rewriteFilterConditionForPropertyKeys(condition, propertyKeys);

  // Coerce properties to the correct types for expression evaluation
  const coercedProps: Record<string, string | number | boolean> = {};
  for (const [k, v] of Object.entries(props)) {
    if (typeof v === "string" || typeof v === "number" || typeof v === "boolean") {
      coercedProps[k] = v;
    } else if (v !== null && v !== undefined) {
      coercedProps[k] = String(v);
    }
  }

  try {
    return evaluateRuleExpression(resolvedCondition, coercedProps);
  } catch {
    return false;
  }
}

/**
 * Apply filter conditions to instances, returning only those that match.
 */
function filterInstances(instances: DmsInstance[], condition: string | undefined): DmsInstance[] {
  if (!condition) {
    return instances;
  }
  return instances.filter((inst) => evaluateInstanceFilter(inst, condition));
}

/**
 * Compute COUNT aggregate: number of filtered instances.
 */
function aggregateCount(instances: DmsInstance[]): number {
  return instances.length;
}

/**
 * Compute ANY aggregate: true if any filtered instance matches an optional condition.
 */
function aggregateAny(instances: DmsInstance[], condition: string | undefined): boolean {
  if (condition) {
    return instances.some((inst) => evaluateInstanceFilter(inst, condition));
  }
  return instances.length > 0;
}

/**
 * Compute ALL aggregate: true if all filtered instances match an optional condition.
 * Vacuous truth: returns true if no instances.
 */
function aggregateAll(instances: DmsInstance[], condition: string | undefined): boolean {
  if (instances.length === 0) {
    return true; // Vacuous truth
  }
  if (condition) {
    return instances.every((inst) => evaluateInstanceFilter(inst, condition));
  }
  return true; // All instances exist
}

/**
 * Compute MIN aggregate: minimum numeric value of a property across instances.
 */
function aggregateMin(instances: DmsInstance[], property: string): number | undefined {
  if (!property || instances.length === 0) {
    return undefined;
  }

  let min: number | undefined;
  for (const inst of instances) {
    const value = extractProperty(inst, property);
    if (value === undefined || value === null) {
      continue;
    }
    const num = Number(value);
    if (!Number.isFinite(num)) {
      continue;
    }
    if (min === undefined || num < min) {
      min = num;
    }
  }
  return min;
}

/**
 * Compute MAX aggregate: maximum numeric value of a property across instances.
 */
function aggregateMax(instances: DmsInstance[], property: string): number | undefined {
  if (!property || instances.length === 0) {
    return undefined;
  }

  let max: number | undefined;
  for (const inst of instances) {
    const value = extractProperty(inst, property);
    if (value === undefined || value === null) {
      continue;
    }
    const num = Number(value);
    if (!Number.isFinite(num)) {
      continue;
    }
    if (max === undefined || num > max) {
      max = num;
    }
  }
  return max;
}

/**
 * Pre-compute aggregation over a filtered relation set, producing named scalar context values.
 * These scalars are fed into the expression engine as regular identifiers.
 *
 * @param instances - Related instances
 * @param config - Aggregation configuration
 * @param contextKeyName - Base name for the context key (e.g., "workorder" for "workorder_count")
 * @returns Aggregated values as { contextKey: value } for expression evaluation
 */
export function computeRelationAggregation(
  instances: DmsInstance[],
  config: AggregationConfig,
  contextKeyName: string
): AggregationResult {
  const values: Record<string, number | boolean> = {};
  const errors: string[] = [];

  try {
    switch (config.function) {
      case "COUNT": {
        // COUNT with optional filter condition
        const filtered = filterInstances(instances, config.condition);
        values[`${contextKeyName}_count`] = aggregateCount(filtered);
        break;
      }

      case "ANY":
        // ANY: true if any instance exists and optionally matches condition
        values[`${contextKeyName}_any`] = aggregateAny(instances, config.condition);
        break;

      case "ALL":
        // ALL: true if all instances match the condition (or all exist if no condition)
        values[`${contextKeyName}_all`] = aggregateAll(instances, config.condition);
        break;

      case "NONE":
        // NONE: true when no instances match the filter (!_any)
        values[`${contextKeyName}_none`] = !aggregateAny(instances, config.condition);
        break;

      case "MIN":
        if (!config.property) {
          errors.push("MIN aggregation requires a property, but none specified");
        } else {
          const filtered = filterInstances(instances, config.condition);
          const minValue = aggregateMin(filtered, config.property);
          if (minValue === undefined) {
            errors.push(`Property '${config.property}' not found or non-numeric on instances`);
            values[`${contextKeyName}_min`] = Number.NaN;
          } else {
            values[`${contextKeyName}_min`] = minValue;
          }
        }
        break;

      case "MAX":
        if (!config.property) {
          errors.push("MAX aggregation requires a property, but none specified");
        } else {
          const filtered = filterInstances(instances, config.condition);
          const maxValue = aggregateMax(filtered, config.property);
          if (maxValue === undefined) {
            errors.push(`Property '${config.property}' not found or non-numeric on instances`);
            values[`${contextKeyName}_max`] = Number.NaN;
          } else {
            values[`${contextKeyName}_max`] = maxValue;
          }
        }
        break;

      default:
        errors.push(`Unknown aggregation function: ${config.function}`);
    }
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    errors.push(`Aggregation error: ${message}`);
  }

  return { values, errors: errors.length > 0 ? errors : undefined };
}
