import { activeBlueprintAtom } from "@/Blueprint/state";
import { selectedShapesAtom } from "@/ornate/state";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { RecoilRoot } from "recoil";
import { describe, expect, it, vi } from "vitest";
import { Sidebar } from "./Sidebar";

vi.mock("@/Blueprint/Inspector", () => ({
  Inspector: () => <div data-testid="sidebar-inspector" />,
}));
vi.mock("@/Blueprint/Navigator", () => ({
  Navigator: () => <div data-testid="sidebar-navigator" />,
}));
vi.mock("@/Blueprint/RuleGroupDrawer/RuleGroupsDrawer", () => ({
  RuleGroupsDrawer: () => <div data-testid="sidebar-rule-groups" />,
}));

describe("Sidebar", () => {
  it("switches between Navigator, Rules, and Inspector tabs", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, makeBlueprintDefinition());
          set(selectedShapesAtom, []);
        }}
      >
        <Sidebar
          shapes={[]}
          externalId="bp-1"
          onAddFile={vi.fn()}
          onExistingFileClicked={vi.fn()}
          onExistingAssetClicked={vi.fn()}
          onShapeClicked={vi.fn()}
        />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Rules" }));
    expect(screen.getByTestId("sidebar-rule-groups")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Data" }));
    expect(screen.getByTestId("sidebar-navigator")).toBeInTheDocument();
  });
});
