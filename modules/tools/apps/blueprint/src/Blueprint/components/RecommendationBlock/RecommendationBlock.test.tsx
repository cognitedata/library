import { RULE_DETAIL_KEYS } from "@/Blueprint/utils/card-field-groups";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { describe, expect, it } from "vitest";
import { AppliedRulesRecommendationsSection, RecommendationBlock } from "./RecommendationBlock";

const BASIS_AND_REFERENCE = [RULE_DETAIL_KEYS.basis, RULE_DETAIL_KEYS.documentReference];

describe("RecommendationBlock", () => {
  it("returns null when no rule detail is visible", () => {
    const { container } = renderWithProviders(
      <RecommendationBlock
        values={{ [RULE_DETAIL_KEYS.basis]: "Limit" }}
        visibleFields={["description", "section:trend"]}
      />
    );
    expect(container.firstChild).toBeNull();
  });

  it("renders visible details in model order with their values", () => {
    renderWithProviders(
      <RecommendationBlock
        values={{
          [RULE_DETAIL_KEYS.basis]: "High vibration threshold exceeded",
          [RULE_DETAIL_KEYS.units]: "mm/s",
          [RULE_DETAIL_KEYS.component]: "Bearing",
        }}
        visibleFields={[RULE_DETAIL_KEYS.units, RULE_DETAIL_KEYS.basis]}
      />
    );
    expect(screen.getByText("Basis")).toBeInTheDocument();
    expect(screen.getByText("High vibration threshold exceeded")).toBeInTheDocument();
    expect(screen.getByText("Units")).toBeInTheDocument();
    expect(screen.getByText("mm/s")).toBeInTheDocument();
    expect(screen.queryByText("Bearing")).not.toBeInTheDocument();
    expect(screen.getAllByText(/^(Basis|Units)$/).map((element) => element.textContent)).toEqual([
      "Basis",
      "Units",
    ]);
  });

  it("shows the empty placeholder for a visible detail without a value", () => {
    renderWithProviders(
      <RecommendationBlock
        values={{}}
        visibleFields={[...BASIS_AND_REFERENCE, RULE_DETAIL_KEYS.description]}
      />
    );
    expect(screen.getByText("Basis")).toBeInTheDocument();
    expect(screen.getByText("Reference")).toBeInTheDocument();
    expect(screen.getByText("Description")).toBeInTheDocument();
    expect(screen.getAllByText("—")).toHaveLength(3);
  });

  it("renders reference as external link when url", () => {
    renderWithProviders(
      <RecommendationBlock
        values={{ [RULE_DETAIL_KEYS.documentReference]: "https://docs.example.com/runbook" }}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    const link = screen.getByRole("link", { name: "https://docs.example.com/runbook" });
    expect(link).toHaveAttribute("href", "https://docs.example.com/runbook");
    expect(link).toHaveAttribute("target", "_blank");
  });

  it("renders plain reference text when not a url", () => {
    renderWithProviders(
      <RecommendationBlock
        values={{ [RULE_DETAIL_KEYS.documentReference]: "Section 4.2" }}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    expect(screen.getByText("Section 4.2")).toBeInTheDocument();
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
  });
});

describe("AppliedRulesRecommendationsSection", () => {
  const blueprint = makeBlueprintDefinition({
    ruleGroups: [
      makeRuleGroup({
        id: "rg-1",
        name: "Critical limit",
        rules: [
          makeRule({
            id: "breach",
            expression: "value > 100",
            output: { fill: "#ef4444" },
            metadata: { basis: "API 610 limit", documentReference: "https://ref.example" },
          }),
          makeRule({ id: "within", expression: "value <= 100", output: { fill: "#22c55e" } }),
        ],
      }),
    ],
  });

  it("shows the empty placeholder when no rule applies", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[]}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    expect(screen.getByText("Applied rules")).toBeInTheDocument();
    expect(screen.getByText("—")).toBeInTheDocument();
  });

  it("shows rule details for alerting fills", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[
          {
            id: "rg-1",
            fill: "hsl(0, 80%, 50%)",
            expression: "value > 100",
            metadata: { basis: "API 610 limit", documentReference: "https://ref.example" },
          },
        ]}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    expect(screen.getByText("Critical limit")).toBeInTheDocument();
    expect(screen.getByText("API 610 limit")).toBeInTheDocument();
  });

  it("shows basis and reference for a non-alerting rule from its group's breach rule", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[{ id: "rg-1", fill: "#22c55e", expression: "value <= 100" }]}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    expect(screen.getByText("API 610 limit")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "https://ref.example" })).toBeInTheDocument();
  });

  it("hides rule details that are turned off", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[{ id: "rg-1", fill: "#ef4444", expression: "value > 100" }]}
        visibleFields={[RULE_DETAIL_KEYS.documentReference]}
      />
    );
    expect(screen.queryByText("Basis")).not.toBeInTheDocument();
    expect(screen.queryByText("API 610 limit")).not.toBeInTheDocument();
    expect(screen.getByText("Reference")).toBeInTheDocument();
  });

  it("skips errored rule outputs", () => {
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[{ id: "rg-1", error: "failed", fill: "hsl(0, 80%, 50%)" }]}
        visibleFields={BASIS_AND_REFERENCE}
      />
    );
    expect(screen.queryByText("Critical limit")).not.toBeInTheDocument();
    expect(screen.getByText("—")).toBeInTheDocument();
  });
});

describe("AppliedRulesRecommendationsSection order", () => {
  it("lists applied rules in the Rules tab order, not the order evaluation returned them in", () => {
    const blueprint = makeBlueprintDefinition({
      ruleGroups: [
        makeRuleGroup({ id: "rg-first", name: "First in tab" }),
        makeRuleGroup({ id: "rg-second", name: "Second in tab" }),
      ],
    });
    renderWithProviders(
      <AppliedRulesRecommendationsSection
        blueprint={blueprint}
        ruleOutputs={[
          { id: "rg-second", fill: "#f00", expression: "a" },
          { id: "rg-first", fill: "#f00", expression: "b" },
        ]}
        visibleFields={[]}
      />
    );
    expect(screen.getAllByText(/in tab$/).map((el) => el.textContent)).toEqual([
      "First in tab",
      "Second in tab",
    ]);
  });
});
