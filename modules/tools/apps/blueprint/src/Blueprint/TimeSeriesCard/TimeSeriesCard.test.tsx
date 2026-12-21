import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { PinnedTimeSeriesCard } from "@/Blueprint/state";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { describe, expect, it, vi } from "vitest";
import { TimeSeriesCard } from "./TimeSeriesCard";

vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => new Map<string, string>(),
}));
vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({ data: [] }),
}));
vi.mock("@/Blueprint/hooks/useQuery/useAssetCardQuery", () => ({
  useTimeSeriesDetailQuery: () => ({ data: undefined, isLoading: false }),
  useTimeSeriesTrendQuery: () => ({ data: [], isLoading: false, error: null }),
  getTrendTimeDomain: () => [0, 1],
}));
vi.mock("@/Blueprint/hooks/useQuery/timeSeriesLatestCache", () => ({
  useTimeSeriesLatestReadings: () => ({
    readings: {
      get: () => ({ value: 12.34, timestamp: Date.now(), unit: "bar" }),
      has: () => true,
      size: 1,
    },
    status: "success",
    dataUpdatedAt: 0,
  }),
}));
vi.mock("@/Blueprint/utils/sparkline-chart", () => ({
  SparklineChart: () => <div data-testid="sparkline-chart" />,
}));

const baseCard: PinnedTimeSeriesCard = {
  id: "card-1",
  shapeId: "shape-ts-1",
  timeSeriesExternalId: "tag-pressure",
  timeSeriesSpace: "cdf_cdm",
  timeSeriesName: "Pressure",
  position: { x: 120, y: 80 },
};

describe("TimeSeriesCard", () => {
  it("renders time series name and latest reading", () => {
    renderWithProviders(<TimeSeriesCard card={baseCard} onClose={vi.fn()} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Pressure")).toBeInTheDocument();
    expect(screen.getByText(/12\.34/)).toBeInTheDocument();
  });
});
