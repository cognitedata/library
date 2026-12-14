import type { SavedBlueprintReport } from "@/Blueprint/reports/reportComparisonTypes";
import * as reportService from "@/Blueprint/service/blueprint-report.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderHookWithProviders } from "@/test-utils/renderWithProviders";
import * as appSdk from "@cognite/app-sdk/react";
import { toast } from "@cognite/cogs.js";
import { QueryClient } from "@tanstack/react-query";
import { waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  RECENT_REPORT_KEEP_MS,
  clearRecentlySavedReports,
  reportQueryKeys,
  useDeleteReport,
  useDownloadReport,
  useReportMarkdown,
  useSaveReport,
  useSavedReports,
} from "./useSavedReports";

const { showToast } = vi.hoisted(() => ({ showToast: vi.fn() }));

// Consumed via direct hook import; stubbed to assert toast notifications without full toast UI.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useOptionalToast: () => ({ showToast, hideToast: vi.fn() }),
}));

// Consumed via direct hook import; stubbed so test controls the Cognite client instance.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Third-party UI library static toast; stubbed so test can spy on error and success toasts.
vi.mock("@cognite/cogs.js", async () => {
  const actual = await vi.importActual<typeof import("@cognite/cogs.js")>("@cognite/cogs.js");
  return {
    ...actual,
    toast: { error: vi.fn(), success: vi.fn() },
  };
});

const sampleReport: SavedBlueprintReport = {
  id: "r-1",
  name: "Report A",
  markdown: "# Report A",
  blueprintExternalId: "bp-1",
  blueprintName: "Plant",
  savedAt: "2025-01-01T00:00:00.000Z",
  savedByEmail: "alice@test.com",
};

// The just-saved set is module state: every test starts without it.
beforeEach(() => clearRecentlySavedReports());

describe("reportQueryKeys", () => {
  it("builds list key with blueprint id or all", () => {
    expect(reportQueryKeys.list("bp-1")).toEqual(["blueprint-reports", "bp-1"]);
    expect(reportQueryKeys.list()).toEqual(["blueprint-reports", "all"]);
  });

  it("builds markdown key from report id", () => {
    expect(reportQueryKeys.markdown("r-1")).toEqual(["blueprint-report-markdown", "r-1"]);
  });
});

describe("useSavedReports", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("returns empty list when sdk is missing", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(null as never);
    const listReports = vi.spyOn(reportService, "listReports");

    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"));

    expect(result.current.fetchStatus).toBe("idle");
    expect(listReports).not.toHaveBeenCalled();
    listReports.mockRestore();
  });

  it("loads reports for a blueprint", async () => {
    const listReports = vi.spyOn(reportService, "listReports").mockResolvedValue([sampleReport]);

    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"));

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(listReports).toHaveBeenCalledWith(expect.anything(), "bp-1");
    expect(result.current.data).toEqual([sampleReport]);
    listReports.mockRestore();
  });

  it("fails (for the lists' 'Couldn't load reports' + Retry) when DMS refuses the listing with a 400", async () => {
    const client = createMockCogniteClient({ project: "p" });
    vi.mocked(client.instances.list).mockRejectedValue(
      Object.assign(new Error("Request failed"), { status: 400 })
    );
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(client);

    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"));

    await waitFor(() => expect(result.current.isError).toBe(true));
    expect(result.current.data).toBeUndefined();
    expect(result.current.error).toMatchObject({ status: 400 });
  });
});

describe("useReportMarkdown", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("returns empty string when reportId is undefined", async () => {
    const getReportMarkdown = vi.spyOn(reportService, "getReportMarkdown");

    const { result } = renderHookWithProviders(() => useReportMarkdown(undefined));

    expect(result.current.fetchStatus).toBe("idle");
    expect(getReportMarkdown).not.toHaveBeenCalled();
    getReportMarkdown.mockRestore();
  });

  it("fetches markdown for a report id", async () => {
    const getReportMarkdown = vi
      .spyOn(reportService, "getReportMarkdown")
      .mockResolvedValue("# Body");

    const { result } = renderHookWithProviders(() => useReportMarkdown("r-1"));

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(getReportMarkdown).toHaveBeenCalledWith(expect.anything(), "r-1");
    expect(result.current.data).toBe("# Body");
    getReportMarkdown.mockRestore();
  });
});

describe("useSaveReport", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("throws when sdk is unavailable", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(null as never);
    const { result } = renderHookWithProviders(() => useSaveReport());

    await expect(
      result.current.mutateAsync({ report: sampleReport, userEmail: "alice@test.com" })
    ).rejects.toThrow("Dune SDK not available");
  });

  it("saves report and invalidates queries", async () => {
    const saveReport = vi.spyOn(reportService, "saveReport").mockResolvedValue(sampleReport);
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
    const invalidate = vi.spyOn(queryClient, "invalidateQueries");
    const { result } = renderHookWithProviders(() => useSaveReport(), { queryClient });

    await result.current.mutateAsync({ report: sampleReport, userEmail: "alice@test.com" });

    expect(saveReport).toHaveBeenCalled();
    expect(invalidate).toHaveBeenCalledWith({ queryKey: reportQueryKeys.all });
    saveReport.mockRestore();
  });
});

describe("useDeleteReport", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("throws when sdk is unavailable", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(null as never);
    const { result } = renderHookWithProviders(() => useDeleteReport());

    await expect(result.current.mutateAsync({ id: "r-1" })).rejects.toThrow(
      "Dune SDK not available"
    );
  });

  it("deletes report on success", async () => {
    const deleteReport = vi.spyOn(reportService, "deleteReport").mockResolvedValue(undefined);
    const { result } = renderHookWithProviders(() => useDeleteReport());

    await result.current.mutateAsync({ id: "r-1", name: "Q3 review" });

    expect(deleteReport).toHaveBeenCalledWith(expect.anything(), "r-1");
    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith({
        title: 'Deleted report "Q3 review"',
        variant: "delete",
      });
    });
    deleteReport.mockRestore();
  });

  it("falls back to a generic title when the report name is missing", async () => {
    const deleteReport = vi.spyOn(reportService, "deleteReport").mockResolvedValue(undefined);
    const { result } = renderHookWithProviders(() => useDeleteReport());

    await result.current.mutateAsync({ id: "r-1" });

    await waitFor(() => {
      expect(showToast).toHaveBeenCalledWith({ title: "Report deleted", variant: "delete" });
    });
    deleteReport.mockRestore();
  });

  it("shows toast on delete error", async () => {
    vi.spyOn(reportService, "deleteReport").mockRejectedValue(new Error("fail"));
    const { result } = renderHookWithProviders(() => useDeleteReport());

    await expect(result.current.mutateAsync({ id: "r-1" })).rejects.toThrow("fail");
    expect(toast.error).toHaveBeenCalledWith("Failed to delete report. Please try again.");
    expect(showToast).not.toHaveBeenCalled();
  });
});

describe("useDownloadReport", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
  });

  it("throws when sdk is unavailable", async () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(null as never);
    const { result } = renderHookWithProviders(() => useDownloadReport());

    await expect(
      result.current.mutateAsync({ reportId: "r-1", reportName: "Report" })
    ).rejects.toThrow("Dune SDK not available");
  });

  it("downloads report as pdf", async () => {
    const downloadReportAsPdf = vi
      .spyOn(reportService, "downloadReportAsPdf")
      .mockResolvedValue(undefined);
    const { result } = renderHookWithProviders(() => useDownloadReport());

    await result.current.mutateAsync({ reportId: "r-1", reportName: "Report" });

    expect(downloadReportAsPdf).toHaveBeenCalledWith(expect.anything(), "r-1", "Report");
    downloadReportAsPdf.mockRestore();
  });
});

describe("a saved report shows at once", () => {
  const listed = (id: string, blueprintExternalId: string, savedAt: string) => ({
    ...sampleReport,
    id,
    blueprintExternalId,
    savedAt,
    markdown: "",
  });
  const older = listed("r-old", "bp-1", "2024-12-01T00:00:00.000Z");
  const other = listed("r-other", "bp-2", "2024-12-02T00:00:00.000Z");
  const saved: SavedBlueprintReport = {
    ...sampleReport,
    id: "r-new",
    savedAt: "2025-02-01T00:00:00.000Z",
  };

  let queryClient: QueryClient;
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient({ project: "p" }));
    queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
    });
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  const save = async () => {
    vi.spyOn(reportService, "saveReport").mockResolvedValue(saved);
    const { result } = renderHookWithProviders(() => useSaveReport(), { queryClient });
    await result.current.mutateAsync({ report: saved, userEmail: "alice@test.com" });
  };

  it("goes into its own blueprint's list and the all list, never another blueprint's", async () => {
    // The refetch after the save lags: it comes back without the new report.
    vi.spyOn(reportService, "listReports").mockImplementation(async (_sdk, bp) =>
      bp === "bp-1" ? [older] : bp === "bp-2" ? [other] : [other, older]
    );
    queryClient.setQueryData(reportQueryKeys.list("bp-1"), [older]);
    queryClient.setQueryData(reportQueryKeys.list("bp-2"), [other]);
    queryClient.setQueryData(reportQueryKeys.list(), [other, older]);

    await save();

    const ids = (bp?: string) =>
      (queryClient.getQueryData(reportQueryKeys.list(bp)) as SavedBlueprintReport[]).map(
        (r) => r.id
      );
    expect(ids("bp-1")).toEqual(["r-new", "r-old"]);
    expect(ids()).toEqual(["r-new", "r-other", "r-old"]);
    expect(ids("bp-2")).toEqual(["r-other"]);
    // Lists never carry markdown; the report's own content cache does, so it opens at once.
    expect(
      (queryClient.getQueryData(reportQueryKeys.list("bp-1")) as SavedBlueprintReport[])[0].markdown
    ).toBe("");
    expect(queryClient.getQueryData(reportQueryKeys.markdown("r-new"))).toBe("# Report A");

    // A lagging refetch keeps it.
    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"), { queryClient });
    await waitFor(() => expect(result.current.isFetching).toBe(false));
    await queryClient.refetchQueries({ queryKey: reportQueryKeys.list("bp-1") });
    expect(ids("bp-1")).toEqual(["r-new", "r-old"]);
  });

  it("is kept for a minute only: after that the server's list decides", async () => {
    const now = Date.now();
    vi.spyOn(Date, "now").mockReturnValue(now);
    vi.spyOn(reportService, "listReports").mockResolvedValue([older]);
    await save();

    vi.mocked(Date.now).mockReturnValue(now + RECENT_REPORT_KEEP_MS + 1);
    const { result } = renderHookWithProviders(() => useSavedReports("bp-1"), { queryClient });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    await queryClient.refetchQueries({ queryKey: reportQueryKeys.list("bp-1") });
    expect(
      (queryClient.getQueryData(reportQueryKeys.list("bp-1")) as SavedBlueprintReport[]).map(
        (r) => r.id
      )
    ).toEqual(["r-old"]);
  });

  it("a report deleted right after its save never comes back", async () => {
    vi.spyOn(reportService, "listReports").mockResolvedValue([older]);
    vi.spyOn(reportService, "deleteReport").mockResolvedValue(undefined);
    queryClient.setQueryData(reportQueryKeys.list("bp-1"), [older]);
    await save();

    const { result } = renderHookWithProviders(() => useDeleteReport(), { queryClient });
    await result.current.mutateAsync({ id: "r-new" });
    await queryClient.refetchQueries({ queryKey: reportQueryKeys.list("bp-1") });
    expect(
      (queryClient.getQueryData(reportQueryKeys.list("bp-1")) as SavedBlueprintReport[]).map(
        (r) => r.id
      )
    ).toEqual(["r-old"]);
    expect(queryClient.getQueryData(reportQueryKeys.markdown("r-new"))).toBeUndefined();
  });
});
