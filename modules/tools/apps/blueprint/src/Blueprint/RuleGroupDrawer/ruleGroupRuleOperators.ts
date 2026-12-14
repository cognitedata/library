/** Natural-language rule operators and their expression symbols (used in RuleGroupDrawer). */
export const RULE_OPERATORS = [
  "greater than",
  "greater than or equal to",
  "equal to",
  "less than",
  "less than or equal to",
  "not equal to",
  "between",
] as const;

export type RuleOperator = (typeof RULE_OPERATORS)[number];

export const OPERATOR_SYMBOLS: Record<RuleOperator, string> = {
  "greater than": ">",
  "greater than or equal to": ">=",
  "equal to": "==",
  "less than": "<",
  "less than or equal to": "<=",
  "not equal to": "!=",
  between: "between",
};

export const SYMBOL_TO_OPERATOR: Record<string, RuleOperator> = {
  ">": "greater than",
  ">=": "greater than or equal to",
  "==": "equal to",
  "<": "less than",
  "<=": "less than or equal to",
  "!=": "not equal to",
};

/** Symbols shown on operator buttons — expression syntax (OPERATOR_SYMBOLS) is unchanged. */
export const OPERATOR_BUTTON_LABELS: Record<RuleOperator, string> = {
  "greater than": ">",
  "greater than or equal to": ">=",
  "equal to": "=",
  "less than": "<",
  "less than or equal to": "<=",
  "not equal to": "≠",
  between: "between",
};
