import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import TopBar from "./TopBar";

const navigateMock = vi.fn();

// Consumed via direct hook import; stubbed so test controls navigation state and spy.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({ navigate: navigateMock, currentPage: "blueprint" as const }),
  };
});

describe("TopBar", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders untitled when no title provided", () => {
    renderWithProviders(<TopBar />, {
      user: { email: "john.doe@example.com", role: "editor" },
    });
    expect(screen.getByText("Untitled Blueprint")).toBeInTheDocument();
    expect(screen.getByLabelText("john.doe@example.com")).toHaveTextContent("JD");
  });

  it("renders read-only title when not editable", () => {
    renderWithProviders(<TopBar title="My Blueprint" isEditable={false} />, {
      user: { email: "solo@example.com", role: "viewer" },
    });
    expect(screen.getByText("My Blueprint")).toBeInTheDocument();
    expect(screen.getByLabelText("solo@example.com")).toHaveTextContent("SO");
  });

  it("shows a View only chip with the reason it was given", () => {
    renderWithProviders(
      <TopBar
        title="My Blueprint"
        isEditable={false}
        viewOnlyReason="Shared with you as view only"
      />,
      { user: { email: "solo@example.com", role: "viewer" } }
    );
    const chip = screen.getByTestId("view-only-chip");
    expect(chip).toHaveTextContent("View only");
    expect(chip.closest("[data-disabled-reason]")?.getAttribute("data-disabled-reason")).toBe(
      "Shared with you as view only"
    );
  });

  it("shows no chip without a reason", () => {
    renderWithProviders(<TopBar title="Draft" isEditable />, {
      user: { email: "a@b.co", role: "editor" },
    });
    expect(screen.queryByTestId("view-only-chip")).not.toBeInTheDocument();
  });

  it("shows saving state and locks title editing", () => {
    renderWithProviders(<TopBar title="Draft" isEditable isSaving />, {
      user: { email: "a@b.co", role: "editor" },
    });
    expect(screen.getByText("Saving…")).toBeInTheDocument();
    expect(screen.queryByLabelText("Edit blueprint name")).not.toBeInTheDocument();
  });

  it("explains the locked title with a 'Saving…' tooltip anchor, and only then", () => {
    const { unmount } = renderWithProviders(
      <TopBar title="Draft" isEditable isExplicitSavePending />,
      { user: { email: "a@b.co", role: "editor" } }
    );
    const title = screen.getByText("Draft");
    expect(title.closest("[data-disabled-reason]")?.getAttribute("data-disabled-reason")).toBe(
      "Saving…"
    );
    unmount();

    renderWithProviders(<TopBar title="Draft" isEditable />, {
      user: { email: "a@b.co", role: "editor" },
    });
    expect(screen.getByText("Draft").closest("[data-disabled-reason]")).toBeNull();
  });

  it("keeps the title rendered in the same DOM element when lock state toggles", () => {
    const { rerender } = renderWithProviders(
      <TopBar title="My Blueprint" isEditable isExplicitSavePending={false} />,
      { user: { email: "a@b.co", role: "editor" } }
    );
    const titleElBefore = screen.getByText("My Blueprint");

    rerender(<TopBar title="My Blueprint" isEditable isExplicitSavePending={true} />);
    const titleElLocked = screen.getByText("My Blueprint");
    expect(titleElLocked).toBe(titleElBefore);
    expect(titleElLocked.getAttribute("contenteditable")).toBe("false");
    expect(titleElLocked.textContent).toBe("My Blueprint");

    rerender(<TopBar title="My Blueprint" isEditable isExplicitSavePending={false} />);
    const titleElUnlocked = screen.getByText("My Blueprint");
    expect(titleElUnlocked).toBe(titleElBefore);
    expect(titleElUnlocked.getAttribute("contenteditable")).toBe("true");
    expect(titleElUnlocked.textContent).toBe("My Blueprint");
  });

  it("shows last saved relative time when not saving", () => {
    const recent = new Date(Date.now() - 30_000);
    renderWithProviders(<TopBar title="Saved" isEditable lastSavedAt={recent} />, {
      user: { email: "user@test.com", role: "editor" },
    });
    expect(screen.getByText(/^Saved /)).toBeInTheDocument();
  });

  it("shows 'Saved just now' for very recent saves", () => {
    renderWithProviders(<TopBar title="Fresh" lastSavedAt={new Date()} />, {
      user: { email: "user@test.com", role: "editor" },
    });
    expect(screen.getByText("Saved just now")).toBeInTheDocument();
  });

  it("navigates home on back button click", async () => {
    const user = userEvent.setup();
    renderWithProviders(<TopBar title="Go" />, {
      user: { email: "user@test.com", role: "editor" },
    });
    await user.click(screen.getByLabelText("Back to home"));
    expect(navigateMock).toHaveBeenCalledWith("home");
  });

  it("calls onTitleChange on blur when editable", async () => {
    const onTitleChange = vi.fn();
    const user = userEvent.setup();
    renderWithProviders(<TopBar title="Old" isEditable onTitleChange={onTitleChange} />, {
      user: { email: "user@test.com", role: "editor" },
    });
    const editable = document.querySelector("[contenteditable='true']");
    expect(editable).toBeTruthy();
    if (editable) {
      editable.textContent = "New Title";
      await user.click(editable);
      await user.tab();
    }
    expect(onTitleChange).toHaveBeenCalled();
  });

  it("startRenameRef focuses the title and selects its text, like the pencil", () => {
    const startRenameRef = { current: null as (() => void) | null };
    renderWithProviders(
      <TopBar title="My Blueprint" isEditable startRenameRef={startRenameRef} />,
      {
        user: { email: "user@test.com", role: "editor" },
      }
    );
    const editable = document.querySelector("[contenteditable='true']") as HTMLElement;
    expect(startRenameRef.current).toBeTypeOf("function");

    act(() => startRenameRef.current?.());

    expect(document.activeElement).toBe(editable);
    expect(window.getSelection()?.toString()).toBe("My Blueprint");
  });

  it("startRenameRef does nothing while the title is locked", () => {
    const startRenameRef = { current: null as (() => void) | null };
    renderWithProviders(
      <TopBar title="Draft" isEditable isSaving startRenameRef={startRenameRef} />,
      {
        user: { email: "user@test.com", role: "editor" },
      }
    );

    act(() => startRenameRef.current?.());

    expect(document.activeElement).toBe(document.body);
  });

  it("renders custom actions slot", () => {
    renderWithProviders(<TopBar title="T" actions={<button type="button">Share</button>} />, {
      user: { email: "user@test.com", role: "editor" },
    });
    expect(screen.getByRole("button", { name: "Share" })).toBeInTheDocument();
  });

  it("renders trailing actions after the save status, right before the avatar", () => {
    renderWithProviders(
      <TopBar
        title="T"
        lastSavedAt={new Date()}
        actions={<button type="button">Share</button>}
        trailingActions={<button type="button">Atlas</button>}
      />,
      { user: { email: "user@test.com", role: "editor" } }
    );

    const atlas = screen.getByRole("button", { name: "Atlas" });
    const savedText = screen.getByText("Saved just now");
    const avatar = screen.getByLabelText("user@test.com");
    expect(
      savedText.compareDocumentPosition(atlas) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(atlas.nextElementSibling).toBe(avatar);
  });

  it("uses question mark initials when email local part is empty", () => {
    renderWithProviders(<TopBar />, {
      user: { email: "@example.com", role: "editor" },
    });
    expect(screen.getByLabelText("@example.com")).toHaveTextContent("?");
  });
});
