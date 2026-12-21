import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import * as reportService from "@/Blueprint/service/blueprint-report.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import * as appSdk from "@cognite/app-sdk/react";
import { waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { reportQueryKeys, useReportMarkdown, useSavedReports } from "./useSavedReports";

vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast: vi.fn(), hideToast: vi.fn() }),
}));
vi.mock("@cognite/app-sdk/react", () => ({ useCogniteSdk: vi.fn() }));

const sampleReport: SavedBlueprintReport = {
  id: "r-1",
  name: "Report A",
  markdown: "# Report A",
  blueprintExternalId: "bp-1",
  blueprintName: "Plant",
  savedAt: "2025-01-01T00:00:00.000Z",
  savedByEmail: "alice@test.com",
};

describe("useSavedReports", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("builds list and markdown query keys", () => {
    expect(reportQueryKeys.list("bp-1")).toEqual(["blueprint-reports", "bp-1"]);
    expect(reportQueryKeys.list()).toEqual(["blueprint-reports", "all"]);
    expect(reportQueryKeys.markdown("r-1")).toEqual(["blueprint-report-markdown", "r-1"]);
  });

  it("loads reports for a blueprint and stays idle without sdk", async () => {
    const listReports = vi.spyOn(reportService, "listReports").mockResolvedValue([sampleReport]);
    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"));
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(result.current.data).toEqual([sampleReport]);
    listReports.mockRestore();

    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(null as never);
    const idle = renderHookWithProviders(() => useSavedReports("bp-1"));
    expect(idle.result.current.fetchStatus).toBe("idle");
  });

  it("surfaces 400 error when listing fails", async () => {
    const client = createMockCogniteClient({ project: "p" });
    vi.mocked(client.instances.list).mockRejectedValue(
      Object.assign(new Error("Request failed"), { status: 400 })
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"));
    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(result.current.error).toMatchObject({ status: 400 });
  });

  it("useReportMarkdown stays idle when reportId is undefined", () => {
    const { result } = renderHookWithProviders(() => useReportMarkdown(undefined));
    expect(result.current.fetchStatus).toBe("idle");
  });
});
