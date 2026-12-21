import { explicitSaveInProgressAtom } from "@/Blueprint/state";
import { makeRule } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { GradientRuleForm, RuleForm } from "./RuleGroupDrawer";

const useRelationPropertiesQueryMock = vi.hoisted(() =>
  vi.fn(() => ({ data: [], isLoading: false, error: null as Error | null }))
);

vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => useRelationPropertiesQueryMock(),
}));

vi.mock("@/contexts/NavigationContext", () => ({
  useOptionalNavigation: () => undefined,
}));

vi.mock("@/Blueprint/hooks/useIsSuperUser", () => ({
  useIsSuperUser: () => false,
}));

vi.mock("@/ornate/react/components", () => ({
  StyleSelector: ({
    onChange,
  }: { onChange?: (next: { fill?: string; stroke?: string }) => void }) => (
    <button
      type="button"
      data-testid="style-selector-stub"
      onClick={() => onChange?.({ fill: "#ff0000" })}
    >
      Style
    </button>
  ),
}));

vi.mock("react-best-gradient-color-picker", () => ({
  default: ({ onChange }: { onChange?: (color: string) => void }) => (
    <button
      type="button"
      data-testid="gradient-color-picker-stub"
      onClick={() => onChange?.("linear-gradient(90deg, #111 0%, #eee 100%)")}
    >
      Pick gradient
    </button>
  ),
}));

beforeEach(() => {
  useRelationPropertiesQueryMock.mockReturnValue({ data: [], isLoading: false, error: null });
});

describe("RuleForm", () => {
  it("renders new rule form with apply and cancel", async () => {
    const onCancel = vi.fn();
    renderWithProviders(<RuleForm defaultName="New rule" onDone={vi.fn()} onCancel={onCancel} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByRole("button", { name: "Apply" })).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onCancel).toHaveBeenCalled();
  });

  it("prefills from existing single-value rule", () => {
    const rule = makeRule({
      name: "High pressure",
      expression: "pressure > 100",
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "pressure",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    renderWithProviders(<RuleForm existingRule={rule} onDone={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByDisplayValue("High pressure")).toBeInTheDocument();
  });

  it("adds a second condition row and validates Apply disabled while explicit save is in progress", async () => {
    renderWithProviders(
      <RecoilRoot initializeState={({ set }) => set(explicitSaveInProgressAtom, true)}>
        <RuleForm defaultName="New rule" onDone={vi.fn()} />
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByRole("button", { name: "Apply" })).toBeDisabled();
    await userEvent.click(screen.getByRole("button", { name: "Add condition" }));
    expect(screen.getByText("Condition 2")).toBeInTheDocument();
  });
});

describe("GradientRuleForm", () => {
  it("updates attribute and min/max inputs and applies gradient rule", async () => {
    const onDone = vi.fn();
    renderWithProviders(<GradientRuleForm onDone={onDone} onCancel={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });

    await userEvent.clear(screen.getByLabelText("Attribute"));
    await userEvent.type(screen.getByLabelText("Attribute"), "corrosion");
    await userEvent.clear(screen.getByLabelText("Min"));
    await userEvent.type(screen.getByLabelText("Min"), "0");
    await userEvent.clear(screen.getByLabelText("Max"));
    await userEvent.type(screen.getByLabelText("Max"), "100");
    await userEvent.click(screen.getByRole("button", { name: "Apply" }));

    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({ expression: expect.stringContaining("corrosion") })
    );
  });

  it("prefills attribute and bounds from existing gradient rule", () => {
    const rule = makeRule({
      type: "gradient",
      expression: "0 <= corrosion <= 100",
      gradient: "linear-gradient(90deg, #000 0%, #fff 100%)",
      output: {
        fill: "linear-gradient(90deg, #000 0%, #fff 100%)",
        colorScale: ["#000", "#fff"],
        colorDomain: [0, 1],
      },
    });
    renderWithProviders(
      <GradientRuleForm existingRule={rule} onDone={vi.fn()} onCancel={vi.fn()} />,
      {
        mockClient: createMockCogniteClient(),
      }
    );
    expect(screen.getByLabelText("Attribute")).toHaveValue("corrosion");
    expect(screen.getByLabelText("Min")).toHaveValue("0");
    expect(screen.getByLabelText("Max")).toHaveValue("100");
  });
});
