import type { Rule, RuleOutput } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";

import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";

import {
  BLUEPRINT_RELATION_BINDINGS_META_KEY,
  mergeRuleMetadataForDmsUpsert,
} from "@/Blueprint/service/blueprint-dms-helpers";
import {
  anyAllBooleanLiteral,
  bindingHasRelationSemantics,
  bindingHasResolvableRelationSemantics,
  enrichedPropertyBindingsForRule,
  expandRelationConditionsFromCompoundFilter,
  formatRelationFilterClause,
  inferRelationAggregationFn,
  isRelationRuleGroup,
  mergeRelationFilterConditions,
  parseAnyAllAggregationMatch,
  parseRelationRuleExpression,
  parseRelationRuleExpressions,
  primaryRelationBindingForRule,
  relationContextKeyForExpression,
  resolveFilterPropertyOption,
  rewriteFilterConditionForPropertyKeys,
  ruleHasRelationBinding,
  splitRelationFilterConditions,
} from "./relation-rule-parse";

const config = {
  Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
} as const;

describe("parseRelationRuleExpression", () => {
  it("parses activities_count > 2 back into form fields", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 2",
      output: { fill: "#ff0000" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };

    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed).not.toBeNull();
    expect(parsed?.property).toBe("activities");
    expect(parsed?.aggregationFn).toBe("COUNT");
    expect(parsed?.thresholdOperator).toBe("greater than");
    expect(parsed?.thresholdValue).toBe("2");
    expect(parsed?.relationLinkProperty).toBe("asset");
  });

  it("resolves Asset data source when AI put relationView on propertyBinding.view", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "workOrders_count > 0",
      output: { fill: "#ef4444" },
      propertyBinding: [
        {
          space: TEST_RELATION_SPACE,
          view: "WorkOrder",
          version: "v1",
          property: "workOrders",
          extractor: "METADATA",
          relationView: TEST_WORK_ORDER_VIEW,
          relationLinkProperty: "asset",
        },
      ],
    };

    const parsed = parseRelationRuleExpression(rule, {
      Asset: { space: "sp_enterprise_read_only", externalId: "EnterpriseAsset", version: "v1" },
    } as never);
    expect(parsed?.property).toBe("workOrders");
    expect(parsed?.dataSourceKey).toBe("Asset");
    expect(parsed?.aggregationFn).toBe("COUNT");
  });

  it("parses activities_any == false as inverse aggregation match", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_any == false",
      output: { fill: "#00ff00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: 'Status == "COMP"',
        },
      ],
    };

    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.aggregationFn).toBe("ANY");
    expect(parsed?.aggregationMatch).toBe("inverse");
    expect(parsed?.filterProperty).toBe("Status");
    expect(parsed?.filterValue).toBe("COMP");
    expect(parseAnyAllAggregationMatch("activities_any == false", "activities", "ANY")).toBe(
      "inverse"
    );
  });
});

describe("mergeRelationFilterConditions", () => {
  it("merges multiple != clauses with or combinator", () => {
    const a = formatRelationFilterClause("Status", "not equal to", "CLOSE");
    const b = formatRelationFilterClause("Status", "not equal to", "COMP");
    const merged = mergeRelationFilterConditions(a, b, "or");
    expect(merged).toBe('Status != "CLOSE" or Status != "COMP"');
  });

  it("round-trips split of merged compound filter", () => {
    const merged = 'Status != "CLOSE" or Status != "COMP" or Status != "CAN"';
    const split = splitRelationFilterConditions(merged);
    expect(split?.combinator).toBe("or");
    expect(split?.parts).toHaveLength(3);
    expect(split?.parts.map((p) => p.filterValue)).toEqual(["CLOSE", "COMP", "CAN"]);
  });
});

describe("expandRelationConditionsFromCompoundFilter", () => {
  it("expands compound filter into multiple condition rows", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_all == true",
      output: { fill: "#ff0000" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: 'Status != "CLOSE" or Status != "COMP" or Status != "CAN"',
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed).not.toBeNull();
    const expanded = expandRelationConditionsFromCompoundFilter(rule, parsed!);
    expect(expanded?.combinator).toBe("or");
    expect(expanded?.conditions).toHaveLength(3);
    expect(expanded?.conditions.map((c) => c.filterValue)).toEqual(["CLOSE", "COMP", "CAN"]);
  });

  it("expands compound filter for COUNT rules", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count == 0",
      output: { fill: "#ff0000" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: 'Status == "CAN" and Status == "CLOSE" and Status == "COMP"',
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.aggregationFn).toBe("COUNT");
    const expanded = expandRelationConditionsFromCompoundFilter(rule, parsed!);
    expect(expanded?.conditions).toHaveLength(3);
    expect(expanded?.conditions.map((c) => c.filterValue)).toEqual(["CAN", "CLOSE", "COMP"]);
  });
});

describe("primaryRelationBindingForRule", () => {
  it("resolves relation view fields from DMS metadata JSON on scalar bindings", () => {
    const fullRule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "workOrders_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const meta = mergeRuleMetadataForDmsUpsert(fullRule);
    const dmsScalarRule: Rule<RuleOutput> = {
      ...fullRule,
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
        },
      ],
      metadata: meta,
    };

    const binding = primaryRelationBindingForRule(dmsScalarRule);
    expect(binding?.relationView?.externalId).toBe("WorkOrder");
    expect(binding?.relationLinkProperty).toBe("asset");
    expect(dmsScalarRule.metadata?.[BLUEPRINT_RELATION_BINDINGS_META_KEY]).toBeTruthy();
  });
});

describe("rewriteFilterConditionForPropertyKeys", () => {
  it("rewrites filter property to match instance casing", () => {
    expect(rewriteFilterConditionForPropertyKeys('status == "CAN"', ["Status", "name"])).toBe(
      'Status == "CAN"'
    );
  });

  it("returns original condition when property keys are empty or already canonical", () => {
    expect(rewriteFilterConditionForPropertyKeys('status == "CAN"', [])).toBe('status == "CAN"');
    expect(rewriteFilterConditionForPropertyKeys('Status == "CAN"', ["Status"])).toBe(
      'Status == "CAN"'
    );
  });
});

describe("formatRelationFilterClause", () => {
  it("formats numeric and string filter values", () => {
    expect(formatRelationFilterClause("value", "greater than", "42")).toBe("value > 42");
    expect(formatRelationFilterClause("status", "equal to", "OPEN")).toBe('status == "OPEN"');
  });
});

describe("parseRelationRuleExpressions", () => {
  it("parses compound and/or expressions across bindings", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 2 and workOrders_any == true",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };

    const parsed = parseRelationRuleExpressions(rule, config as never);
    expect(parsed?.combinator).toBe("and");
    expect(parsed?.conditions).toHaveLength(2);
    expect(parsed?.conditions[0]?.aggregationFn).toBe("COUNT");
    expect(parsed?.conditions[1]?.aggregationFn).toBe("ANY");
  });

  it("returns null when any expression part does not match relation syntax", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 2 and latest_value > 1",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    expect(parseRelationRuleExpressions(rule, config as never)).toBeNull();
  });
});

describe("relation binding helpers", () => {
  it("detects relation semantics across binding shapes", () => {
    expect(
      bindingHasRelationSemantics({
        space: "s",
        view: "RELATION",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        relationLinkProperty: "asset",
      })
    ).toBe(true);
    expect(
      bindingHasResolvableRelationSemantics({
        space: "s",
        view: "RELATION",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        relationLinkProperty: "asset",
      })
    ).toBe(true);
  });

  it("ruleHasRelationBinding and isRelationRuleGroup detect relation rules", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    expect(ruleHasRelationBinding(rule)).toBe(true);
    expect(isRelationRuleGroup({ id: "g1", name: "G", rules: [rule] })).toBe(true);
  });

  it("inferRelationAggregationFn and relationContextKeyForExpression resolve suffix keys", () => {
    const binding = {
      space: "s",
      view: "v",
      version: "v1",
      property: "activities",
      extractor: "NAME" as const,
      relationType: "reverse_direct" as const,
      relationView: { space: "rs", externalId: "Activity", version: "v1" },
      relationLinkProperty: "asset",
    };
    expect(inferRelationAggregationFn(binding, "activities_any == true")).toBe("ANY");
    expect(relationContextKeyForExpression(binding, "activities_count > 0")).toBe(
      "activities_count"
    );
  });

  it("mergeRelationFilterConditions returns next clause when existing is empty", () => {
    expect(mergeRelationFilterConditions(undefined, "a == 1", "and")).toBe("a == 1");
  });

  it("splitRelationFilterConditions returns null for empty or single-part filters", () => {
    expect(splitRelationFilterConditions("")).toBeNull();
    expect(splitRelationFilterConditions("status == Open")).toBeNull();
  });

  it("enrichedPropertyBindingsForRule falls back to rule property bindings", () => {
    const bindings = [
      {
        space: "cdf_cdm",
        view: "CogniteAsset",
        version: "v1",
        property: "activities",
        extractor: "NAME" as const,
        relationType: "reverse_direct" as const,
        relationView: { space: "maint", externalId: "Activity", version: "v1" },
        relationLinkProperty: "asset",
      },
    ];
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: bindings,
    };
    expect(enrichedPropertyBindingsForRule(rule)).toEqual(bindings);
    expect(enrichedPropertyBindingsForRule({ ...rule, propertyBinding: undefined })).toEqual([]);
  });

  it("parseAnyAllAggregationMatch handles inverse polarity", () => {
    expect(parseAnyAllAggregationMatch("activities_all != true", "activities", "ALL")).toBe(
      "inverse"
    );
    expect(anyAllBooleanLiteral("inverse")).toBe("false");
    expect(anyAllBooleanLiteral(undefined)).toBe("true");
  });

  it("resolveFilterPropertyOption matches case-insensitively", () => {
    expect(resolveFilterPropertyOption("status", [{ value: "Status" }])).toBe("Status");
    expect(resolveFilterPropertyOption("  ", [{ value: "Status" }])).toBeUndefined();
  });

  it("parseRelationRuleExpression handles MIN aggregation", () => {
    const minRule: Rule<RuleOutput> = {
      id: "r-min",
      type: "single",
      expression: "pressure_min < 10",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Reading", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(minRule, config as never);
    expect(parsed?.aggregationFn).toBe("MIN");
  });

  it("parseRelationRuleExpression handles MAX and NONE aggregations", () => {
    const maxRule: Rule<RuleOutput> = {
      id: "r-max",
      type: "single",
      expression: "pressure_max > 100",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Reading", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const noneRule: Rule<RuleOutput> = {
      ...maxRule,
      id: "r-none",
      expression: "activities_none == true",
      propertyBinding: [
        {
          ...maxRule.propertyBinding![0]!,
          property: "activities",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
        },
      ],
    };
    expect(parseRelationRuleExpression(maxRule, config as never)?.aggregationFn).toBe("MAX");
    expect(parseRelationRuleExpression(noneRule, config as never)?.aggregationFn).toBe("NONE");
  });

  it("parseRelationRuleExpressions parses OR compound expressions", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 2 or workOrders_any == true",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpressions(rule, config as never);
    expect(parsed?.combinator).toBe("or");
    expect(parsed?.conditions.length).toBeGreaterThanOrEqual(1);
  });

  it("parseRelationRuleExpressions parses AND compound expressions", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-and",
      type: "single",
      expression: "activities_count > 1 and activities_count < 5",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpressions(rule, config as never);
    expect(parsed?.combinator).toBe("and");
    expect(parsed?.conditions).toHaveLength(2);
  });

  it("binding helpers return false for scalar bindings", () => {
    const scalar = {
      space: "s",
      view: "v",
      version: "v1",
      property: "status",
      extractor: "METADATA" as const,
    };
    expect(bindingHasRelationSemantics(scalar)).toBe(false);
    expect(bindingHasResolvableRelationSemantics(scalar)).toBe(false);
    expect(
      ruleHasRelationBinding({
        id: "r",
        type: "single",
        expression: "status == 1",
        output: { fill: "#f00" },
        propertyBinding: [scalar],
      })
    ).toBe(false);
  });

  it("rewriteFilterConditionForPropertyKeys leaves condition when casing already matches", () => {
    expect(rewriteFilterConditionForPropertyKeys('Status == "Open"', ["Status"])).toBe(
      'Status == "Open"'
    );
    expect(mergeRelationFilterConditions("a == 1", "b == 2", "and")).toBe("a == 1 and b == 2");
  });

  it("formatRelationFilterClause supports all comparison operators", () => {
    expect(formatRelationFilterClause("value", "greater than or equal to", "10")).toBe(
      "value >= 10"
    );
    expect(formatRelationFilterClause("value", "less than or equal to", "5")).toBe("value <= 5");
    expect(formatRelationFilterClause("status", "not equal to", "CLOSED")).toBe(
      'status != "CLOSED"'
    );
    expect(formatRelationFilterClause("count", "less than", "0")).toBe("count < 0");
  });

  it("parseRelationRuleExpression returns null for empty expression or non-relation binding", () => {
    const scalarRule: Rule<RuleOutput> = {
      id: "r-scalar",
      type: "single",
      expression: "",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "METADATA",
        },
      ],
    };
    expect(parseRelationRuleExpression(scalarRule, config as never)).toBeNull();

    const emptyExpr: Rule<RuleOutput> = {
      ...scalarRule,
      expression: "activities_count > 0",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    expect(
      parseRelationRuleExpression({ ...emptyExpr, expression: "" }, config as never)
    ).toBeNull();
  });

  it("primaryRelationBindingForRule synthesizes from legacy top-level relation fields", () => {
    const legacyRule: Rule<RuleOutput> = {
      id: "legacy",
      type: "single",
      expression: "workOrders_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "workOrders",
          extractor: "NAME",
        },
      ],
      relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
      relationLinkProperty: "asset",
      relationFilterCondition: 'status == "OPEN"',
    } as Rule<RuleOutput>;
    const binding = primaryRelationBindingForRule(legacyRule);
    expect(binding?.relationView?.externalId).toBe("WorkOrder");
    expect(binding?.relationFilterCondition).toBe('status == "OPEN"');
    expect(ruleHasRelationBinding(legacyRule)).toBe(true);
  });

  it("bindingHasRelationSemantics detects RELATION view bindings", () => {
    expect(
      bindingHasRelationSemantics({
        space: "s",
        view: "RELATION",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        relationLinkProperty: "asset",
      })
    ).toBe(true);
    expect(
      bindingHasResolvableRelationSemantics({
        space: "s",
        view: "RELATION",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        relationLinkProperty: "asset",
      })
    ).toBe(true);
  });

  it("parseAnyAllAggregationMatch handles != true and == false polarities", () => {
    expect(parseAnyAllAggregationMatch("activities_any != true", "activities", "ANY")).toBe(
      "inverse"
    );
    expect(parseAnyAllAggregationMatch("activities_all == 0", "activities", "ALL")).toBe("inverse");
    expect(parseAnyAllAggregationMatch("activities_all == 1", "activities", "ALL")).toBe(
      "positive"
    );
  });

  it("parseRelationRuleExpression resolves file data source from fuzzy view match", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-file",
      type: "single",
      expression: "documents_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteFile",
          version: "v1",
          property: "documents",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "docs", externalId: "Document", version: "v1" },
          relationLinkProperty: "file",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, {
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
    } as never);
    expect(parsed?.dataSourceKey).toBe("File");
  });

  it("parseRelationRuleExpression resolves timeseries data source from config", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-ts",
      type: "single",
      expression: "readings_count > 1",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteTimeSeries",
          version: "v1",
          property: "readings",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Reading", version: "v1" },
          relationLinkProperty: "timeseries",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, {
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
      "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
    } as never);
    expect(parsed?.dataSourceKey).toBe("Time Series");
  });

  it("splitRelationFilterConditions parses AND compound filters", () => {
    const split = splitRelationFilterConditions('Status == "OPEN" and Priority > 2');
    expect(split?.combinator).toBe("and");
    expect(split?.parts).toHaveLength(2);
    expect(split?.parts[0]?.filterOperator).toBe("equal to");
    expect(split?.parts[1]?.filterOperator).toBe("greater than");
  });

  it("inferRelationAggregationFn defaults to COUNT when suffix not found", () => {
    const binding = {
      space: "s",
      view: "v",
      version: "v1",
      property: "activities",
      extractor: "NAME" as const,
      relationType: "reverse_direct" as const,
      relationView: { space: "rs", externalId: "Activity", version: "v1" },
      relationLinkProperty: "asset",
    };
    expect(inferRelationAggregationFn(binding, "unrelated_expr > 0")).toBe("COUNT");
    expect(relationContextKeyForExpression(binding, "no match")).toBeUndefined();
  });

  it("expandRelationConditionsFromCompoundFilter splits OR filters on binding", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-expand",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: 'status == "OPEN" or priority > 2',
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed).not.toBeNull();
    const expanded = expandRelationConditionsFromCompoundFilter(rule, parsed!);
    expect(expanded?.combinator).toBe("or");
    expect(expanded?.conditions.length).toBe(2);
  });

  it("splitRelationFilterConditions parses OR compound filters", () => {
    const split = splitRelationFilterConditions('Status == "OPEN" or Priority > 2');
    expect(split?.combinator).toBe("or");
    expect(split?.parts).toHaveLength(2);
  });

  it("formatRelationFilterClause handles equal to and greater than operators", () => {
    expect(formatRelationFilterClause("count", "equal to", "3")).toBe("count == 3");
    expect(formatRelationFilterClause("count", "greater than", "0")).toBe("count > 0");
  });

  it("mergeRuleMetadataForDmsUpsert preserves relation bindings meta", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const merged = mergeRuleMetadataForDmsUpsert(rule);
    expect(merged?.[BLUEPRINT_RELATION_BINDINGS_META_KEY]).toBeTruthy();
  });

  it("parseRelationRuleExpression parses less than or equal threshold", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-lte",
      type: "single",
      expression: "activities_count <= 3",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.thresholdOperator).toBe("less than or equal to");
    expect(parsed?.thresholdValue).toBe("3");
  });

  it("rewriteFilterConditionForPropertyKeys rewrites property casing", () => {
    expect(rewriteFilterConditionForPropertyKeys("status == Open", ["Status"])).toBe(
      'Status == "Open"'
    );
  });

  it("formatRelationFilterClause handles between operator and single-quoted values", () => {
    expect(formatRelationFilterClause("threshold", "between", "5")).toBe("threshold == 5");
    expect(formatRelationFilterClause("status", "equal to", "OPEN")).toBe('status == "OPEN"');
    expect(formatRelationFilterClause("value", "not equal to", "")).toBe('value != ""');
  });

  it("expandRelationConditionsFromCompoundFilter returns null without compound filter", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-none",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed).not.toBeNull();
    expect(expandRelationConditionsFromCompoundFilter(rule, parsed!)).toBeNull();
    expect(
      expandRelationConditionsFromCompoundFilter(
        {
          ...rule,
          propertyBinding: [{ ...rule.propertyBinding![0]!, relationFilterCondition: undefined }],
        },
        parsed!
      )
    ).toBeNull();
  });

  it("parseRelationRuleExpression resolves exact view triple match in config", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-exact",
      type: "single",
      expression: "workOrders_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "sp_asset",
          view: "EnterpriseAsset",
          version: "v2",
          property: "workOrders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, {
      Asset: { space: "sp_asset", externalId: "EnterpriseAsset", version: "v2" },
    } as never);
    expect(parsed?.dataSourceKey).toBe("Asset");
  });

  it("bindingHasRelationSemantics detects resolvable link without relationType", () => {
    const binding = {
      space: "s",
      view: "SomeView",
      version: "v1",
      property: "orders",
      extractor: "NAME" as const,
      relationView: { space: "rs", externalId: "Order", version: "v1" },
      relationLinkProperty: "asset",
    };
    expect(bindingHasRelationSemantics(binding)).toBe(true);
    expect(bindingHasResolvableRelationSemantics(binding)).toBe(true);
  });

  it("ruleHasRelationBinding detects legacy top-level relation fields", () => {
    const legacyOnly = {
      id: "legacy",
      type: "single",
      expression: "x > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "METADATA",
        },
      ],
      relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
      relationLinkProperty: "asset",
    } as Rule<RuleOutput>;
    expect(ruleHasRelationBinding(legacyOnly)).toBe(true);
    expect(isRelationRuleGroup({ id: "g", name: "G", rules: [legacyOnly] })).toBe(true);
  });

  it("parseRelationRuleExpressions returns null when bindings lack relation semantics", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-scalar",
      type: "single",
      expression: "status_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "METADATA",
        },
      ],
    };
    expect(parseRelationRuleExpressions(rule, config as never)).toBeNull();
  });

  it("splitRelationFilterConditions strips wrapping parentheses from parts", () => {
    const split = splitRelationFilterConditions('(Status == "OPEN") and (Priority > 2)');
    expect(split?.combinator).toBe("and");
    expect(split?.parts[0]?.filterValue).toBe("OPEN");
    expect(split?.parts[1]?.filterOperator).toBe("greater than");
  });

  it("resolveFilterPropertyOption returns exact option match", () => {
    expect(resolveFilterPropertyOption("Status", [{ value: "Status" }, { value: "name" }])).toBe(
      "Status"
    );
  });

  it("parseRelationRuleExpression parses triple-equals threshold and not-equal operator", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-triple",
      type: "single",
      expression: 'activities_count === "5"',
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.thresholdOperator).toBe("equal to");
    expect(parsed?.thresholdValue).toBe("5");

    const neRule: Rule<RuleOutput> = {
      ...rule,
      id: "r-ne",
      expression: "activities_count != 0",
    };
    expect(parseRelationRuleExpression(neRule, config as never)?.thresholdOperator).toBe(
      "not equal to"
    );
  });

  it("parseRelationRuleExpression uses compound filter first part when present", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-compound",
      type: "single",
      expression: "activities_all == true",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: 'Status == "OPEN" and Priority > 1',
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.filterProperty).toBe("Status");
    expect(parsed?.filterValue).toBe("OPEN");
  });

  it("findDataSourceKeyForBinding falls back to first configured view", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-fallback",
      type: "single",
      expression: "links_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "unknown",
          view: "UnknownView",
          version: "v9",
          property: "links",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Link", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, {
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    } as never);
    expect(parsed?.dataSourceKey).toBe("Asset");
  });

  it("isRelationRuleGroup returns false for scalar-only groups", () => {
    expect(
      isRelationRuleGroup({
        id: "g-scalar",
        name: "Scalar",
        rules: [
          {
            id: "r1",
            type: "single",
            expression: "status == 1",
            output: { fill: "#f00" },
            propertyBinding: [
              {
                space: "s",
                view: "v",
                version: "v1",
                property: "status",
                extractor: "METADATA",
              },
            ],
          },
        ],
      })
    ).toBe(false);
  });

  it("parseRelationRuleExpression resolves reverse_direct binding via exact Asset config match", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-reverse",
      type: "single",
      expression: "orders_count >= 1",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "orders",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Order", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: "priority > 1",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.aggregationFn).toBe("COUNT");
    expect(parsed?.thresholdOperator).toBe("greater than or equal to");
    expect(parsed?.filterProperty).toBe("priority");
  });

  it("bindingHasResolvableRelationSemantics returns true for reverse_direct bindings", () => {
    expect(
      bindingHasResolvableRelationSemantics({
        space: "s",
        view: "v",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationType: "reverse_direct",
        relationView: { space: "rs", externalId: "WO", version: "v1" },
        relationLinkProperty: "asset",
      })
    ).toBe(true);
  });

  it("rewriteFilterConditionForPropertyKeys leaves unparseable conditions unchanged", () => {
    expect(rewriteFilterConditionForPropertyKeys("not a filter", ["Status"])).toBe("not a filter");
  });

  it("parseAnyAllAggregationMatch returns positive for unmatched expressions", () => {
    expect(parseAnyAllAggregationMatch("other_expr > 0", "activities", "ANY")).toBe("positive");
  });

  it("parseRelationRuleExpression returns null when expression does not match any suffix", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-nomatch",
      type: "single",
      expression: "latest_value > 1",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    expect(parseRelationRuleExpression(rule, config as never)).toBeNull();
  });

  it("mergeRelationFilterConditions preserves existing clause when merging first part", () => {
    expect(mergeRelationFilterConditions(undefined, 'status == "OPEN"', "and")).toBe(
      'status == "OPEN"'
    );
  });

  it("primaryRelationBindingForRule returns undefined when legacy fields incomplete", () => {
    const rule: Rule<RuleOutput> = {
      id: "legacy-partial",
      type: "single",
      expression: "x > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "status",
          extractor: "METADATA",
        },
      ],
      relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
    } as Rule<RuleOutput>;
    expect(primaryRelationBindingForRule(rule)).toBeUndefined();
  });

  it("parseRelationRuleExpressions returns null when expression is empty", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-empty",
      type: "single",
      expression: "",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };
    expect(parseRelationRuleExpressions(rule, config as never)).toBeNull();
  });

  it("bindingHasRelationSemantics returns true for reverse_direct type alone", () => {
    expect(
      bindingHasRelationSemantics({
        space: "s",
        view: "v",
        version: "v1",
        property: "p",
        extractor: "NAME",
        relationType: "reverse_direct",
      })
    ).toBe(true);
  });

  it("parseRelationRuleExpression uses single filter part when compound split unavailable", () => {
    const rule: Rule<RuleOutput> = {
      id: "r-single-filter",
      type: "single",
      expression: "activities_count > 0",
      output: { fill: "#f00" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "Activity", version: "v1" },
          relationLinkProperty: "asset",
          relationFilterCondition: "priority >= 2",
        },
      ],
    };
    const parsed = parseRelationRuleExpression(rule, config as never);
    expect(parsed?.filterOperator).toBe("greater than or equal to");
    expect(parsed?.filterValue).toBe("2");
  });

  it("anyAllBooleanLiteral returns true for positive and undefined matches", () => {
    expect(anyAllBooleanLiteral("positive")).toBe("true");
    expect(anyAllBooleanLiteral(undefined)).toBe("true");
  });
});
