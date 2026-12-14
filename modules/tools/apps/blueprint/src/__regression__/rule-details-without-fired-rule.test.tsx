import { describe, expect, it } from "vitest";

import { AppliedRulesRecommendationsSection } from "@/Blueprint/components/RecommendationBlock/RecommendationBlock";
import { RULE_DETAIL_FIELDS } from "@/Blueprint/utils/card-field-groups";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";

const ALL_DETAILS = RULE_DETAIL_FIELDS.map((field) => field.key);

const blueprint = makeBlueprintDefinition({
  ruleGroups: [
    makeRuleGroup({
      id: "rg-import",
      name: "Corrosion limits",
      rules: [
        makeRule({
          id: "breach",
          expression: "latest_value > 10",
          output: { fill: "#ef4444" },
          propertyBinding: [
            {
              space: "sp",
              view: "TS",
              version: "v1",
              property: "latest_value",
              extractor: "CURRENT_VALUE",
            },
          ],
          metadata: {
            basis: "Operating limit",
            documentReference: "Doc 7",
            description: "Discharge pressure",
            component: "Pump seal",
            units: "bar",
          },
        }),
        makeRule({ id: "within", expression: "latest_value <= 10", output: { fill: "#22c55e" } }),
      ],
    }),
  ],
  shapeRuleGroups: { "shape-1": ["rg-import"] },
});

/**
 * Regression: with every rule detail turned on, the card showed nothing when "Applied rules" was
 * off or no rule had fired, although the values sit in the rule definition (spreadsheet import).
 */
describe("rule details without a fired rule", () => {
  it("shows every turned-on detail from the rule definition when applied rules is off", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[]}
        visibleFields={ALL_DETAILS}
        showFired={false}
        shapeId="shape-1"
        context="Time Series"
      />
    );
    expect(screen.queryByText("Applied rules")).not.toBeInTheDocument();
    for (const value of ["Operating limit", "Doc 7", "Discharge pressure", "Pump seal", "bar"]) {
      expect(screen.getByText(value)).toBeInTheDocument();
    }
    expect(screen.getByText(/Corrosion limits/)).toBeInTheDocument();
  });

  it("also shows them next to an empty applied-rules list", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[]}
        visibleFields={ALL_DETAILS}
        shapeId="shape-1"
        context="Time Series"
      />
    );
    expect(screen.getByText("Applied rules")).toBeInTheDocument();
    expect(screen.getByText("Operating limit")).toBeInTheDocument();
  });

  it("lists rules of disabled groups and disabled rules nowhere", () => {
    const disabled = makeBlueprintDefinition({
      ...blueprint,
      ruleGroups: [{ ...blueprint.ruleGroups![0]!, enabled: false }],
    });
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={disabled}
        visibleFields={ALL_DETAILS}
        showFired={false}
        shapeId="shape-1"
        context="Time Series"
      />
    );
    expect(screen.queryByText("Operating limit")).not.toBeInTheDocument();
  });

  it("reads details stored under other spellings of the keys", () => {
    const spelled = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({
          id: "rg-import",
          name: "G",
          rules: [
            makeRule({
              id: "r",
              expression: "latest_value > 1",
              output: { fill: "#ef4444" },
              metadata: { Reason: "From sheet", DocumentReference: "Ref 1" },
            }),
          ],
        }),
      ],
      shapeRuleGroups: { "shape-1": ["rg-import"] },
    });
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={spelled}
        visibleFields={ALL_DETAILS}
        showFired={false}
        shapeId="shape-1"
        context="Asset"
      />
    );
    expect(screen.getByText("From sheet")).toBeInTheDocument();
    expect(screen.getByText("Ref 1")).toBeInTheDocument();
  });
});
