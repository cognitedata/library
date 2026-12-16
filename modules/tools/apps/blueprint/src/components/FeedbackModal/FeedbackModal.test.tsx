import { FeedbackModal } from "@/components/FeedbackModal/FeedbackModal";
import { FeedbackProvider } from "@/contexts/FeedbackContext";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const showToastMock = vi.fn();

// Collaborator is a static service; stubbed to avoid live network requests when submitting feedback.
vi.mock("@/services/feedback.service", () => ({
  insertFeedbackRow: vi.fn().mockResolvedValue(undefined),
}));

// Consumed via a direct hook import; stubbed to capture toast alerts without mounting ToastProvider.
vi.mock("@/components/Toast/ToastProvider", () => ({
  useToast: () => ({ showToast: showToastMock }),
}));

function renderFeedbackModal(
  props?: Partial<{ visible: boolean; onClose: () => void }>,
  options?: { user?: { email: string; id: string; role: "editor" | "viewer" } | undefined }
) {
  const onClose = props?.onClose ?? vi.fn();
  return {
    onClose,
    ...renderWithProviders(
      <FeedbackProvider>
        <FeedbackModal visible={props?.visible ?? true} onClose={onClose} />
      </FeedbackProvider>,
      {
        mockClient: createMockCogniteClient({ project: "test" }),
        user:
          options && "user" in options
            ? options.user
            : { email: "user@test.com", id: "user-1", role: "editor" },
      }
    ),
  };
}

describe("FeedbackModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("shows signing-in message when user is not ready", () => {
    renderFeedbackModal(undefined, { user: undefined });
    expect(
      screen.getByText(/Submit will be available once your session is ready/i)
    ).toBeInTheDocument();
  });

  it("submits feedback and closes on success", async () => {
    const user = userEvent.setup();
    const { insertFeedbackRow } = await import("@/services/feedback.service");
    const onClose = vi.fn();

    renderFeedbackModal({ onClose });

    await user.click(screen.getByRole("button", { name: "Select type..." }));
    await user.click(screen.getByText("Bug Report"));
    await user.type(screen.getByPlaceholderText("Please describe your feedback..."), "Great app");
    await user.click(screen.getByRole("button", { name: "Submit" }));

    expect(insertFeedbackRow).toHaveBeenCalled();
    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Feedback submitted", variant: "success" })
    );
    expect(onClose).toHaveBeenCalled();
  });

  it("shows error toast when submission fails", async () => {
    const { insertFeedbackRow } = await import("@/services/feedback.service");
    vi.mocked(insertFeedbackRow).mockRejectedValueOnce(new Error("network"));
    const user = userEvent.setup();

    renderFeedbackModal();
    await user.click(screen.getByRole("button", { name: "Select type..." }));
    await user.click(screen.getByText("Feature Request"));
    await user.type(screen.getByPlaceholderText("Please describe your feedback..."), "Broken flow");
    await user.click(screen.getByRole("button", { name: "Submit" }));

    expect(showToastMock).toHaveBeenCalledWith(
      expect.objectContaining({ title: "Could not submit feedback", variant: "error" })
    );
  });

  it("resets fields when reopened", async () => {
    const user = userEvent.setup();
    const { rerender } = renderFeedbackModal();

    await user.type(screen.getByPlaceholderText("Please describe your feedback..."), "Some notes");

    rerender(
      <FeedbackProvider>
        <FeedbackModal visible={false} onClose={vi.fn()} />
      </FeedbackProvider>
    );
    rerender(
      <FeedbackProvider>
        <FeedbackModal visible onClose={vi.fn()} />
      </FeedbackProvider>
    );

    expect(screen.getByPlaceholderText("Please describe your feedback...")).toHaveValue("");
  });
});
