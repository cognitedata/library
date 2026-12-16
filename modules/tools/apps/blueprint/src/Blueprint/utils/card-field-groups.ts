/** A card field that is not a view property. Its key has a ":", which DMS property identifiers can't. */
export type BuiltInCardField = {
  key: string;
  label: string;
  defaultVisible: boolean;
};

export type RuleDetailField = BuiltInCardField & {
  /** Key in `Rule.metadata` and in the fired `RuleOutput.metadata`. */
  metadataKey: string;
};

export const CARD_SECTION_KEYS = {
  linkedTimeSeries: "section:linkedTimeSeries",
  latestValue: "section:latestValue",
  trend: "section:trend",
  appliedRules: "section:appliedRules",
} as const;

export const RULE_DETAIL_KEYS = {
  basis: "rule:basis",
  documentReference: "rule:documentReference",
  description: "rule:description",
  component: "rule:component",
  units: "rule:units",
} as const;

export const RULE_DETAIL_FIELDS: readonly RuleDetailField[] = [
  { key: RULE_DETAIL_KEYS.basis, label: "Basis", metadataKey: "basis", defaultVisible: true },
  {
    key: RULE_DETAIL_KEYS.documentReference,
    label: "Reference",
    metadataKey: "documentReference",
    defaultVisible: true,
  },
  {
    key: RULE_DETAIL_KEYS.description,
    label: "Description",
    metadataKey: "description",
    defaultVisible: false,
  },
  {
    key: RULE_DETAIL_KEYS.component,
    label: "Component",
    metadataKey: "component",
    defaultVisible: false,
  },
  { key: RULE_DETAIL_KEYS.units, label: "Units", metadataKey: "units", defaultVisible: false },
];

const APPLIED_RULES_SECTION: BuiltInCardField = {
  key: CARD_SECTION_KEYS.appliedRules,
  label: "Applied rules",
  defaultVisible: true,
};

export const ASSET_CARD_SECTION_FIELDS: readonly BuiltInCardField[] = [
  { key: CARD_SECTION_KEYS.linkedTimeSeries, label: "Linked time series", defaultVisible: true },
  APPLIED_RULES_SECTION,
];

export const TIMESERIES_CARD_SECTION_FIELDS: readonly BuiltInCardField[] = [
  { key: CARD_SECTION_KEYS.latestValue, label: "Latest value", defaultVisible: true },
  { key: CARD_SECTION_KEYS.trend, label: "Trend", defaultVisible: true },
  APPLIED_RULES_SECTION,
];

export const ASSET_CARD_BUILT_IN_FIELDS: readonly BuiltInCardField[] = [
  ...ASSET_CARD_SECTION_FIELDS,
  ...RULE_DETAIL_FIELDS,
];

export const TIMESERIES_CARD_BUILT_IN_FIELDS: readonly BuiltInCardField[] = [
  ...TIMESERIES_CARD_SECTION_FIELDS,
  ...RULE_DETAIL_FIELDS,
];

const BUILT_IN_FIELD_KEYS = new Set(
  [...ASSET_CARD_BUILT_IN_FIELDS, ...TIMESERIES_CARD_BUILT_IN_FIELDS].map((field) => field.key)
);

export function isBuiltInCardFieldKey(key: string): boolean {
  return BUILT_IN_FIELD_KEYS.has(key);
}

export type CardFieldOption = {
  key: string;
  label: string;
  /** Hover text; the property identifier for view properties, the group for built-in fields. */
  title?: string;
  /** View property identifier, searched besides the label. Built-in fields have none. */
  identifier?: string;
};

export type CardFieldGroup = {
  title: string;
  options: CardFieldOption[];
};

/** Alphabetical by label (numbers in natural order, case and accents ignored), then by key. */
export function compareCardFieldOptions(a: CardFieldOption, b: CardFieldOption): number {
  return (
    a.label.localeCompare(b.label, undefined, { numeric: true, sensitivity: "base" }) ||
    (a.key < b.key ? -1 : a.key > b.key ? 1 : 0)
  );
}

const sortedOptions = (options: CardFieldOption[]) => [...options].sort(compareCardFieldOptions);

/**
 * The card field picker's groups: the card's view properties, its sections and the rule details,
 * each listed alphabetically. Only the picker uses this order; the card's own rows keep theirs.
 */
export function buildCardFieldGroups(
  propertyKeys: readonly string[],
  labelForProperty: (key: string) => string,
  sectionFields: readonly BuiltInCardField[]
): CardFieldGroup[] {
  return [
    {
      title: "Properties",
      options: sortedOptions(
        propertyKeys.map((key) => ({
          key,
          label: labelForProperty(key),
          title: key,
          identifier: key,
        }))
      ),
    },
    {
      title: "Sections",
      options: sortedOptions(
        sectionFields.map(({ key, label }) => ({ key, label, title: `Section: ${label}` }))
      ),
    },
    {
      title: "Rules",
      options: sortedOptions(
        RULE_DETAIL_FIELDS.map(({ key, label }) => ({
          key,
          label,
          title: `Rule detail: ${label}`,
        }))
      ),
    },
  ];
}

/**
 * Keeps the options whose label (or property identifier) contains `query`; internal keys such as
 * `rule:…` are never searched. Groups left without options are dropped.
 */
export function filterCardFieldGroups(
  groups: readonly CardFieldGroup[],
  query: string
): CardFieldGroup[] {
  const needle = query.trim().toLowerCase();
  return groups
    .map((group) => ({
      ...group,
      options: needle
        ? group.options.filter(
            (option) =>
              option.label.toLowerCase().includes(needle) ||
              Boolean(option.identifier?.toLowerCase().includes(needle))
          )
        : group.options,
    }))
    .filter((group) => group.options.length > 0);
}
