import { RecoilRoot } from "recoil";
import { describe, expect, it } from "vitest";

import { BaseRuleControl } from "@/Blueprint/Blueprint/RuleControl/RuleControl";
import { makeRuleGroup } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";

/**
 * Regression: a text (or drawing) linked to a time series listed its assigned rule group in the
 * Inspector as "Awaiting evaluation..." for good. Every group starts switched off when a blueprint
 * opens and evaluation skips a group that is off, so no result ever arrives; the list now says the
 * group is turned off. A group that is on and has no result yet still says "Awaiting evaluation...".
 */
describe("Inspector rules list for a group that is off", () => {
  const renderControl = (enabled: boolean) =>
    renderWithProviders(
      <RecoilRoot>
        <BaseRuleControl
          ruleGroups={[
            makeRuleGroup({ id: "rg-371", name: "371 - D723, D724 - interface level", enabled }),
          ]}
          shapeKey="text-linked-ts"
          shapeRuleGroupIds={["rg-371"]}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

  it("says turned off instead of awaiting evaluation", () => {
    renderControl(false);
    expect(screen.getByText("Turned off. Switch it on in the Rules tab")).toBeInTheDocument();
    expect(screen.queryByText("Awaiting evaluation...")).not.toBeInTheDocument();
  });

  it("still waits for a group that is on", () => {
    renderControl(true);
    expect(screen.getByText("Awaiting evaluation...")).toBeInTheDocument();
  });
});
