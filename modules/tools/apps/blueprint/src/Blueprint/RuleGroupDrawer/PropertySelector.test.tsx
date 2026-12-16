import { PropertySelector } from "@/Blueprint/RuleGroupDrawer/PropertySelector";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";

const useRelationPropertiesQueryMock = vi.hoisted(() =>
  vi.fn(() => ({
    data: undefined as
      | Array<{ identifier: string; dmDisplayName?: string; category: string }>
      | undefined,
    isLoading: false,
    error: null as Error | null,
  }))
);

// Consumed via direct hook import; stubbed to supply test relation properties without DMS calls.
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => useRelationPropertiesQueryMock(),
}));

describe("PropertySelector", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    useRelationPropertiesQueryMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: null,
    });
  });

  it("renders plain Input when space/view/version missing", () => {
    const onChange = vi.fn();
    renderWithProviders(
      <PropertySelector space="" view="" version="" value="foo" onChange={onChange} />,
      { mockClient: createMockCogniteClient() }
    );

    const input = screen.getByPlaceholderText("Property (variable name)");
    expect(input).toBeInTheDocument();
    expect(input).toHaveAttribute("value", "foo");
  });

  it("shows loading placeholder while properties load", () => {
    useRelationPropertiesQueryMock.mockReturnValue({
      data: undefined,
      isLoading: true,
      error: null,
    });

    renderWithProviders(
      <PropertySelector space="s" view="v" version="1" value="" onChange={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByPlaceholderText("Loading properties...")).toBeDisabled();
  });

  it("renders Select from view properties when loaded", () => {
    useRelationPropertiesQueryMock.mockReturnValue({
      data: [
        { identifier: "pressure", dmDisplayName: "Pressure", category: "scalar" },
        { identifier: "temp", dmDisplayName: "Temperature", category: "scalar" },
      ],
      isLoading: false,
      error: null,
    });

    renderWithProviders(
      <PropertySelector space="s" view="Equipment" version="v1" value="temp" onChange={vi.fn()} />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Temperature")).toBeInTheDocument();
  });

  it("prepends extraOptions when API returns no properties", () => {
    useRelationPropertiesQueryMock.mockReturnValue({
      data: [],
      isLoading: false,
      error: null,
    });

    renderWithProviders(
      <PropertySelector
        space="s"
        view="v"
        version="1"
        value="__latest_value__"
        onChange={vi.fn()}
        extraOptions={[{ value: "__latest_value__", label: "Latest value" }]}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Latest value")).toBeInTheDocument();
  });

  it("preserves saved property when not returned by view properties (AI edit round-trip)", () => {
    const onChange = vi.fn();
    useRelationPropertiesQueryMock.mockReturnValue({
      data: [
        { identifier: "activities", dmDisplayName: "Activities", category: "reverse_direct" },
        { identifier: "description", dmDisplayName: "Description", category: "scalar" },
      ],
      isLoading: false,
      error: null,
    });

    renderWithProviders(
      <PropertySelector
        space="s"
        view="EnterpriseAsset"
        version="v1"
        value="workOrders"
        onChange={onChange}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("workOrders")).toBeInTheDocument();
    expect(onChange).not.toHaveBeenCalledWith("");
  });
});
