export type Rule = {
  id: string;
  expression: string;
  result: Record<string, string>;
  propertyBinding?: PropertyBinding[];
};

export type RuleGroup = {
  id: string;
  name: string;
  rules: Rule[];
};

export type ShapeAttribute = {
  id: string;
  name: string;
  type: "TIMESERIES" | "ASSET";
  externalId: string;
  extractor: "CURRENT_VALUE" | "METADATA" | "TIMESTAMP" | "NAME";
  subExtractor?: string;
};

export type PropertyBinding = {
  space: string;
  view: string;
  version: string;
  property: string;
  extractor: ShapeAttribute["extractor"];
  subExtractor?: string;
  // Relation-based rule fields (optional for backwards compatibility)
  relationType?: "reverse_direct";
  relationView?: { space: string; externalId: string; version: string };
  relationLinkProperty?: string;
  relationFilterBindings?: PropertyBinding[];
  /** Filter condition for ANY/ALL aggregations, e.g. `status == "Overdue"` */
  relationFilterCondition?: string;
};

export type SmartShape = {
  shapeId: string;
  attributes: Record<string, ShapeAttribute>;
  ruleGroups: RuleGroup[];
};
