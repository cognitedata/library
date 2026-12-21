import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { AssetCard } from "./AssetCard";

const assetQuery = { data: undefined as Record<string, unknown> | undefined, isLoading: false };

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({ data: [{ identifier: "description", category: "scalar" }] }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useAssetDetailsQuery: () => assetQuery,
  useAssetTimeSeriesQuery: () => ({ data: [], isLoading: false }),
  useAssetSparklineQuery: () => ({ data: [], isLoading: false, error: null }),
}));
vi.mock("@/Blueprint/hooks/useQuery/timeSeriesLatestCache", () => ({
  useTimeSeriesLatestReadings: () => ({
    readings: { get: () => undefined, has: () => false, size: 0 },
    status: "success",
    dataUpdatedAt: 0,
  }),
}));
vi.mock("@/Blueprint/utils/sparkline-chart", () => ({
  SparklineChart: () => <div data-testid="asset-sparkline" />,
}));

describe("AssetCard", () => {
  beforeEach(() => {
    assetQuery.data = undefined;
    assetQuery.isLoading = false;
  });

  it("shows loading state and asset name", () => {
    assetQuery.isLoading = true;
    const { rerender } = renderWithProviders(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Loading details...")).toBeInTheDocument();

    assetQuery.isLoading = false;
    rerender(
      <AssetCard
        assetExternalId="asset-1"
        assetName="Pump 101"
        position={{ x: 10, y: 20 }}
        onClose={vi.fn()}
      />
    );
    expect(screen.getByText("Pump 101")).toBeInTheDocument();
  });
});
