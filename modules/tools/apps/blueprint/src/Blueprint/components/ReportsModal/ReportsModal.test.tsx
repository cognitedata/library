import { EMPTY_AGENT_REPLY_ERROR } from "@/Blueprint/agent/useAgentChat";
import { ReportsModal } from "@/Blueprint/components/ReportsModal/ReportsModal";
import { useBlueprintAgentChat } from "@/Blueprint/providers/BlueprintAgentChatContext";
import { loadCustomerReportGenerationPrompt } from "@/config/loadCustomerConfig";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const sendRawMessage = vi.fn();
const createSession = vi.fn(() => ({ sendRawMessage }));
const deleteReportMutate = vi.fn();
const downloadReportMutate = vi.fn();
const showToastMock = vi.fn();
const savedReportsState = vi.hoisted(() => ({
  data: [] as Array<{
    id: string;
    name: string;
    markdown: string;
    blueprintExternalId: string;
    blueprintName: string;
    savedAt: string;
    savedByEmail: string;
  }>,
  isLoading: false,
  isError: false,
  isFetching: false,
  refetch: vi.fn(),
}));
const appConfigState = vi.hoisted(() => ({
  application: { agentExternalId: "agent-1" } as { agentExternalId?: string },
}));

// Configuration loader is a static import; stubbed to supply canned report prompts in tests.
vi.mock("@/config/loadCustomerConfig", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/config/loadCustomerConfig")>();
  return {
    ...actual,
    loadCustomerReportGenerationPrompt: vi.fn(() => "CUSTOMER_REPORT_PROMPT_FROM_FIXTURE"),
  };
});

// Consumed via direct hook import; stubbed to provide app configuration without provider setup.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({
    config: {},
    accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    application: appConfigState.application,
    isLoading: false,
    canEdit: false,
    setConfig: vi.fn(),
    setAccessControl: vi.fn(),
  }),
}));

// Consumed via direct hook import; stubbed to control agent chat state without chat provider.
vi.mock("@/Blueprint/providers/BlueprintAgentChatContext", () => ({
  useBlueprintAgentChat: vi.fn(),
}));

// Consumed via direct hook import; stubbed to mock saved report queries and mutations.
vi.mock("@/Blueprint/reports/useSavedReports", () => ({
  useSavedReports: () => savedReportsState,
  useDeleteReport: () => ({ mutate: deleteReportMutate }),
  useDownloadReport: () => ({ mutate: downloadReportMutate }),
  useSaveReport: () => ({ mutate: vi.fn(), isPending: false }),
  useReportMarkdown: () => ({ data: "# Saved body", isLoading: false, isError: false }),
}));

// Child dialog component stubbed to isolate modal tests from complex child dialog state.
vi.mock("@/Blueprint/reports/SaveBlueprintReportDialog", () => ({
  SaveBlueprintReportDialog: ({
    open,
    onOpenChange,
    onSaved,
  }: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    onSaved?: (report: Record<string, string>) => void;
  }) =>
    open ? (
      <div data-testid="save-report-dialog">
        <button type="button" onClick={() => onOpenChange(false)}>
          Close save dialog
        </button>
        <button
          type="button"
          onClick={() =>
            onSaved?.({
              id: "r-just-saved",
              name: "Just saved",
              markdown: "# Just saved",
              blueprintExternalId: "bp-1",
              blueprintName: "Test Blueprint",
              savedAt: "2025-02-01T00:00:00.000Z",
              savedByEmail: "user@test.com",
            })
          }
        >
          Pretend saved
        </button>
      </div>
    ) : null,
}));

// Consumed via direct hook import; stubbed to spy on toast notifications in tests.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast: showToastMock }),
}));

function renderModal(overrides?: { visible?: boolean; onClose?: () => void }) {
  const onClose = overrides?.onClose ?? vi.fn();
  return {
    onClose,
    ...renderWithProviders(
      <ReportsModal
        visible={overrides?.visible ?? true}
        onClose={onClose}
        blueprintExternalId="bp-1"
        blueprintName="Test Blueprint"
        savedByEmail="user@test.com"
      />,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("ReportsModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    appConfigState.application = { agentExternalId: "agent-1" };
    savedReportsState.data = [];
    savedReportsState.isLoading = false;
    vi.mocked(useBlueprintAgentChat).mockReturnValue({ progress: null, createSession });
    sendRawMessage.mockResolvedValue({ success: true, text: "# Generated report" });
  });

  it("sendRawMessage uses customer-loaded report template, not a hardcoded src constant", async () => {
    renderWithProviders(
      <ReportsModal
        visible
        onClose={() => {}}
        blueprintExternalId="bp-1"
        blueprintName="Test Blueprint"
        savedByEmail="user@test.com"
      />,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    const generateButtons = screen.getAllByRole("button", { name: "Generate new report" });
    fireEvent.click(generateButtons[0]!);

    await waitFor(() => {
      expect(loadCustomerReportGenerationPrompt).toHaveBeenCalled();
      expect(createSession).toHaveBeenCalled();
      expect(sendRawMessage).toHaveBeenCalledWith("CUSTOMER_REPORT_PROMPT_FROM_FIXTURE");
    });
  });

  it("does not hardcode customer report section headings in component source", () => {
    const { readFileSync } = require("node:fs");
    const { resolve } = require("node:path");
    const src = readFileSync(
      resolve(process.cwd(), "src/Blueprint/components/ReportsModal/ReportsModal.tsx"),
      "utf8"
    );
    expect(src).not.toContain("Executive summary");
    expect(src).not.toContain("BLUEPRINT_REPORT_GENERATION_PROMPT");
    expect(src).toContain("loadCustomerReportGenerationPrompt");
  });

  it("shows generation error when sendRawMessage fails", async () => {
    sendRawMessage.mockResolvedValue({ success: false, error: "Agent unavailable" });
    renderModal();

    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);

    await waitFor(() => {
      expect(screen.getByText("Agent unavailable")).toBeInTheDocument();
    });
  });

  it("shows an error instead of an empty draft when the reply has no text", async () => {
    sendRawMessage.mockResolvedValue({ success: true, text: "  \n " });
    renderModal();

    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);

    await waitFor(() => {
      expect(screen.getByText(EMPTY_AGENT_REPLY_ERROR)).toBeInTheDocument();
    });
    expect(screen.queryByText("New report")).not.toBeInTheDocument();
  });

  it("resets draft state when modal is hidden and reopened", async () => {
    const { rerender } = renderWithProviders(
      <ReportsModal
        visible
        onClose={() => {}}
        blueprintExternalId="bp-1"
        blueprintName="Test Blueprint"
        savedByEmail="user@test.com"
      />,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);
    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Generated report" })).toBeInTheDocument();
    });

    rerender(
      <ReportsModal
        visible={false}
        onClose={() => {}}
        blueprintExternalId="bp-1"
        blueprintName="Test Blueprint"
        savedByEmail="user@test.com"
      />
    );
    rerender(
      <ReportsModal
        visible
        onClose={() => {}}
        blueprintExternalId="bp-1"
        blueprintName="Test Blueprint"
        savedByEmail="user@test.com"
      />
    );

    expect(screen.queryByRole("heading", { name: "Generated report" })).not.toBeInTheDocument();
    expect(screen.getByText("No saved reports yet for this blueprint.")).toBeInTheDocument();
  });

  it("prompts to discard unsaved draft edits before closing", async () => {
    const onClose = vi.fn();
    renderModal({ onClose });

    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);
    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Generated report" })).toBeInTheDocument();
    });

    fireEvent.click(screen.getByRole("tab", { name: "Edit text" }));
    fireEvent.change(
      screen.getByLabelText("Technical editor for report text and formatting symbols"),
      {
        target: { value: "# Edited draft" },
      }
    );
    fireEvent.click(screen.getByRole("button", { name: "Close" }));

    expect(screen.getByText("Discard unsaved changes?")).toBeInTheDocument();
    expect(onClose).not.toHaveBeenCalled();

    fireEvent.click(screen.getByRole("button", { name: "Discard" }));
    expect(onClose).toHaveBeenCalled();
  });

  it("opens save dialog on Cmd+S when draft has content", async () => {
    renderModal();

    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);
    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Generated report" })).toBeInTheDocument();
    });

    fireEvent.keyDown(window, { key: "s", metaKey: true });
    expect(screen.getByTestId("save-report-dialog")).toBeInTheDocument();
  });

  it("shows a just-saved report even before the list holds it", async () => {
    renderModal();
    fireEvent.click(screen.getAllByRole("button", { name: "Generate new report" })[0]!);
    await waitFor(() => {
      expect(screen.getByRole("heading", { name: "Generated report" })).toBeInTheDocument();
    });
    fireEvent.keyDown(window, { key: "s", metaKey: true });
    fireEvent.click(screen.getByRole("button", { name: "Pretend saved" }));

    expect(savedReportsState.data).toEqual([]);
    expect(screen.getByRole("heading", { name: "Just saved" })).toBeInTheDocument();
    expect(screen.queryByText("No report selected")).not.toBeInTheDocument();
  });

  it("disables generate when agent is not configured", () => {
    appConfigState.application = {};
    renderModal();
    const generateButtons = screen.getAllByRole("button", { name: "Generate new report" });
    expect(generateButtons[0]).toBeDisabled();
    expect(screen.getByText("application.agentExternalId")).toBeInTheDocument();
  });

  it("calls download mutation and surfaces errors via toast", async () => {
    savedReportsState.data = [
      {
        id: "r1",
        name: "Quarterly",
        markdown: "# Q",
        blueprintExternalId: "bp-1",
        blueprintName: "Test Blueprint",
        savedAt: "2025-06-01T00:00:00.000Z",
        savedByEmail: "user@test.com",
      },
    ];
    downloadReportMutate.mockImplementation((_args, opts) => {
      opts?.onError?.(new Error("PDF export failed"));
    });

    renderModal();
    await userEvent.click(screen.getByRole("button", { name: "Report actions" }));
    await userEvent.click(screen.getByText("Download as PDF"));

    expect(downloadReportMutate).toHaveBeenCalledWith(
      { reportId: "r1", reportName: "Quarterly" },
      expect.any(Object)
    );
    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Download failed",
        message: "PDF export failed",
        variant: "error",
      })
    );
  });

  it("deletes a report after confirming in the sidebar menu", async () => {
    savedReportsState.data = [
      {
        id: "r-del",
        name: "To delete",
        markdown: "# X",
        blueprintExternalId: "bp-1",
        blueprintName: "Test Blueprint",
        savedAt: "2025-06-01T00:00:00.000Z",
        savedByEmail: "user@test.com",
      },
    ];

    renderModal();
    await userEvent.click(screen.getByRole("button", { name: "Report actions" }));
    await userEvent.click(screen.getByText("Delete"));
    await userEvent.click(screen.getByRole("button", { name: "Delete" }));

    expect(deleteReportMutate).toHaveBeenCalledWith({ id: "r-del", name: "To delete" });
  });
});
