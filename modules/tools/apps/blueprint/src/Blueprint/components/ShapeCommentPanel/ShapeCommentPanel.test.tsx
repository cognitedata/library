import {
  ShapeCommentPanel,
  accessRightsToMentionEmails,
  accessRightsToMentionOptions,
  renderCommentText,
} from "@/Blueprint/components/ShapeCommentPanel/ShapeCommentPanel";
import type { BlueprintComment } from "@/Blueprint/typings";
import { makeBlueprintComment } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY } from "@/utils/commentReadState";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockRefetch = vi.fn();
const mockBlueprintRefetch = vi.fn();
const mockSaveMutateAsync = vi.fn();
const mockResolveMutate = vi.fn();
const mockSendRawMessage = vi.fn();

let blueprintRows: BlueprintComment[] = [];
let shapeRows: BlueprintComment[] = [];
let blueprintLoading = false;
let shapeLoading = false;
let resourceDesc = { context: { name: "Pump" }, description: "", loading: false };

// Consumed via a direct hook import; stubbed to supply test comments without live DMS queries.
vi.mock("@/Blueprint/hooks/useQuery/useShapeCommentsQuery", () => ({
  useShapeCommentsQuery: (_bpId: string, shapeId: string | null, enabled: boolean) => {
    if (!enabled) {
      return { data: [], isLoading: false, refetch: vi.fn() };
    }
    if (shapeId == null) {
      return {
        data: blueprintRows,
        isLoading: blueprintLoading,
        refetch: mockBlueprintRefetch,
      };
    }
    return { data: shapeRows, isLoading: shapeLoading, refetch: mockRefetch };
  },
}));

// Consumed via a direct hook import; stubbed to spy on save mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useSaveBlueprintCommentMutation", () => ({
  useSaveBlueprintCommentMutation: () => ({
    mutateAsync: mockSaveMutateAsync,
    isPending: false,
  }),
}));

// Consumed via a direct hook import; stubbed to spy on resolve mutations without network requests.
vi.mock("@/Blueprint/hooks/useMutation/useResolveBlueprintCommentMutation", () => ({
  useResolveBlueprintCommentMutation: () => ({
    mutate: mockResolveMutate,
    isPending: false,
  }),
}));

// Consumed via a direct hook import; stubbed to supply resource metadata without CDF queries.
vi.mock("@/Blueprint/hooks/useShapeResourceDescription", () => ({
  useShapeResourceDescription: () => resourceDesc,
}));

// Consumed via a direct hook import; stubbed to provide agent chat session without mounting its provider.
vi.mock("@/Blueprint/providers/BlueprintAgentChatContext", () => ({
  useBlueprintAgentChat: () => ({
    progress: null,
    createSession: () => ({ sendRawMessage: mockSendRawMessage }),
  }),
}));

const mockAgentId = vi.hoisted(() => ({ value: "blueprint-agent" }));

// Consumed via a direct hook import; stubbed to provide a deterministic agent external ID.
vi.mock("@/Blueprint/agent/agent-availability-context", () => ({
  useBlueprintAgentId: () => mockAgentId.value,
}));

const defaultProps = {
  blueprintExternalId: "bp-1",
  shapeId: null as string | null,
  panelView: "hub" as const,
  open: true,
  onClose: vi.fn(),
  mentionOptions: [{ email: "alice@example.com", displayName: "Alice" }],
  blueprintName: "Plant A",
  commentsByShapeId: new Map<string, BlueprintComment[]>(),
};

describe("renderCommentText", () => {
  it("highlights email mentions", () => {
    const profileMap = new Map([["alice@example.com", "Alice"]]);
    renderWithProviders(
      <span>{renderCommentText("Ping @alice@example.com please", profileMap)}</span>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("@Alice")).toBeInTheDocument();
  });

  it("renders plain text without mention styling", () => {
    renderWithProviders(<span>{renderCommentText("No mentions here")}</span>, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("No mentions here")).toBeInTheDocument();
  });

  it("renders partial @mention tokens without email", () => {
    renderWithProviders(<span>{renderCommentText("Hey @alice")}</span>, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("@alice")).toBeInTheDocument();
  });

  it("keeps raw email mention when profileMap has no entry", () => {
    renderWithProviders(<span>{renderCommentText("Ping @bob@example.com")}</span>, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("@bob@example.com")).toBeInTheDocument();
  });
});

describe("accessRightsToMentionOptions", () => {
  it("dedupes emails and sorts by display name", () => {
    const options = accessRightsToMentionOptions([
      { email: "bob@test.com", name: "Bob", access: "READ" },
      { email: "alice@test.com", name: "Alice", access: "WRITE" },
      { email: "bob@test.com", name: "Bob Duplicate", access: "WRITE" },
    ]);
    expect(options.map((o) => o.email)).toEqual(["alice@test.com", "bob@test.com"]);
  });

  it("returns empty list for undefined access rights", () => {
    expect(accessRightsToMentionOptions(undefined)).toEqual([]);
    expect(accessRightsToMentionEmails(undefined)).toEqual([]);
  });

  it("skips entries without email and uses email as display name fallback", () => {
    const options = accessRightsToMentionOptions([
      { email: "", name: "No Email", access: "READ" },
      { email: "plain@test.com", access: "WRITE" },
    ]);
    expect(options).toEqual([{ email: "plain@test.com", displayName: "plain@test.com" }]);
  });

  it("accessRightsToMentionEmails returns sorted unique emails", () => {
    expect(
      accessRightsToMentionEmails([
        { email: "bob@test.com", name: "Bob", access: "READ" },
        { email: "alice@test.com", name: "Alice", access: "WRITE" },
      ])
    ).toEqual(["alice@test.com", "bob@test.com"]);
  });
});

describe("ShapeCommentPanel", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockAgentId.value = "blueprint-agent";
    blueprintRows = [];
    shapeRows = [];
    blueprintLoading = false;
    shapeLoading = false;
    resourceDesc = { context: { name: "Pump" }, description: "", loading: false };
    mockSaveMutateAsync.mockResolvedValue(undefined);
    mockSendRawMessage.mockResolvedValue({ success: true, text: "Thread summary" });
  });

  it("renders hub title when open in hub view", () => {
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Comments — Plant A")).toBeInTheDocument();
    expect(screen.getByText("No open comments")).toBeInTheDocument();
  });

  it("shows read-only message when canComment is false in hub view", () => {
    renderWithProviders(<ShapeCommentPanel {...defaultProps} canComment={false} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(
      screen.getByText("You don't have access to comment on this blueprint.")
    ).toBeInTheDocument();
  });

  it("calls onClose when close button is clicked", async () => {
    const onClose = vi.fn();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} onClose={onClose} />, {
      mockClient: createMockCogniteClient(),
    });
    await userEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("shows hub loading and empty blueprint-wide states", () => {
    blueprintLoading = true;
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Loading comments…")).toBeInTheDocument();

    blueprintLoading = false;
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("No blueprint-wide comments yet.")).toBeInTheDocument();
  });

  it("renders hub blueprint comments with reply and resolve actions", async () => {
    blueprintRows = [
      makeBlueprintComment({
        externalId: "root-1",
        text: "General issue",
        authorEmail: "alice@example.com",
        parentCommentExternalId: null,
      }),
      makeBlueprintComment({
        externalId: "reply-1",
        text: "Follow up",
        authorEmail: "bob@example.com",
        parentCommentExternalId: "root-1",
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });

    expect(screen.getByText("General issue")).toBeInTheDocument();
    expect(screen.getByText("Follow up")).toBeInTheDocument();

    await user.click(screen.getAllByRole("button", { name: "Reply" })[0]!);
    expect(screen.getByText(/Replying to thread/i)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Resolve" }));
    expect(mockResolveMutate).toHaveBeenCalledWith({
      commentExternalId: "root-1",
      shapeId: null,
    });
  });

  it("posts a blueprint-wide comment from hub composer", async () => {
    const user = userEvent.setup();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.type(
      screen.getByPlaceholderText("Write a general comment… (@ to mention)"),
      "New hub note"
    );
    await user.click(screen.getByRole("button", { name: "Post" }));

    await waitFor(() => {
      expect(mockSaveMutateAsync).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeId: null,
          text: "New hub note",
        })
      );
    });
    expect(mockBlueprintRefetch).toHaveBeenCalled();
  });

  it("lists shape threads in hub and navigates to selected thread", async () => {
    const onSelectShapeThread = vi.fn();
    const commentsByShapeId = new Map<string, BlueprintComment[]>([
      [
        "shape-valve",
        [
          makeBlueprintComment({
            externalId: "shape-c-1",
            shapeId: "shape-valve",
            text: "Valve thread",
            resolved: false,
            parentCommentExternalId: null,
          }),
        ],
      ],
      [BLUEPRINT_LEVEL_COMMENT_MAP_KEY, []],
    ]);

    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        commentsByShapeId={commentsByShapeId}
        getThreadResourceLabel={() => "Valve 101"}
        onSelectShapeThread={onSelectShapeThread}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText(/1 open thread across 1 shape/i)).toBeInTheDocument();
    expect(screen.getByText("Valve 101")).toBeInTheDocument();

    await user.click(screen.getByText("View thread →"));
    expect(onSelectShapeThread).toHaveBeenCalledWith("shape-valve");
  });

  it("renders shape thread view with loading, description, and empty state", () => {
    shapeLoading = true;
    resourceDesc = { context: { name: "Pump" }, description: "High pressure pump", loading: true };
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
        onNavigateToHub={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.getByText("Comments — Pump 101")).toBeInTheDocument();
    expect(screen.getByText("Loading comments…")).toBeInTheDocument();

    shapeLoading = false;
    resourceDesc = {
      context: { name: "Pump" },
      description: "High pressure pump",
      loading: false,
    };
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
        onNavigateToHub={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("High pressure pump")).toBeInTheDocument();
    expect(screen.getByText("No comments yet. Be the first to comment.")).toBeInTheDocument();
  });

  it("navigates back to hub from shape view", async () => {
    const onNavigateToHub = vi.fn();
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
        onNavigateToHub={onNavigateToHub}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: /All comments/i }));
    expect(onNavigateToHub).toHaveBeenCalledTimes(1);
  });

  it("summarizes shape thread and shows dismissible summary", async () => {
    shapeRows = [
      makeBlueprintComment({
        externalId: "s-root",
        text: "Leak detected",
        parentCommentExternalId: null,
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Summarize" }));
    await waitFor(() => {
      expect(screen.getByText("Thread summary")).toBeInTheDocument();
    });

    await user.click(screen.getByRole("button", { name: "Dismiss" }));
    expect(screen.queryByText("Thread summary")).not.toBeInTheDocument();
  });

  it("shows summarize error when agent returns failure", async () => {
    mockSendRawMessage.mockResolvedValueOnce({ success: false, error: "Agent unavailable" });
    shapeRows = [
      makeBlueprintComment({
        externalId: "s-root",
        text: "Leak detected",
        parentCommentExternalId: null,
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Summarize" }));
    expect(await screen.findByText("Agent unavailable")).toBeInTheDocument();
  });

  it("hides summarize button when the Blueprint agent is unavailable", () => {
    mockAgentId.value = "";
    shapeRows = [
      makeBlueprintComment({
        externalId: "s-root",
        text: "Leak detected",
        parentCommentExternalId: null,
      }),
    ];
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
      />,
      { mockClient: createMockCogniteClient() }
    );

    expect(screen.queryByRole("button", { name: "Summarize" })).not.toBeInTheDocument();
  });

  it("shows read-only message in shape view when canComment is false", () => {
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
        canComment={false}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(
      screen.getByText("You don't have access to comment on this blueprint.")
    ).toBeInTheDocument();
  });

  it("does not post when draft is empty", async () => {
    const user = userEvent.setup();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Post" }));
    expect(mockSaveMutateAsync).not.toHaveBeenCalled();
  });

  it("uses default hub title when blueprintName is empty", () => {
    renderWithProviders(<ShapeCommentPanel {...defaultProps} blueprintName="" />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.getByText("Comments")).toBeInTheDocument();
  });

  it("shows plural hub subtitle for multiple open threads", () => {
    const commentsByShapeId = new Map<string, BlueprintComment[]>([
      [
        "shape-a",
        [
          makeBlueprintComment({ externalId: "a1", shapeId: "shape-a", resolved: false }),
          makeBlueprintComment({ externalId: "a2", shapeId: "shape-a", resolved: false }),
        ],
      ],
      [
        "shape-b",
        [makeBlueprintComment({ externalId: "b1", shapeId: "shape-b", resolved: false })],
      ],
    ]);
    renderWithProviders(
      <ShapeCommentPanel {...defaultProps} commentsByShapeId={commentsByShapeId} />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText(/3 open threads across 2 shapes/i)).toBeInTheDocument();
  });

  it("cancels reply mode from hub composer", async () => {
    blueprintRows = [
      makeBlueprintComment({
        externalId: "root-1",
        text: "Needs reply",
        parentCommentExternalId: null,
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Reply" }));
    expect(screen.getByText(/Replying to thread/i)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "cancel" }));
    expect(screen.queryByText(/Replying to thread/i)).not.toBeInTheDocument();
  });

  it("hides resolve action for already resolved comments", () => {
    blueprintRows = [
      makeBlueprintComment({
        externalId: "resolved-1",
        text: "Done",
        resolved: true,
        parentCommentExternalId: null,
      }),
    ];
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });
    expect(screen.queryByRole("button", { name: "Resolve" })).not.toBeInTheDocument();
  });

  it("shows summarize error when agent throws", async () => {
    mockSendRawMessage.mockRejectedValueOnce(new Error("Network down"));
    shapeRows = [
      makeBlueprintComment({
        externalId: "s-root",
        text: "Leak detected",
        parentCommentExternalId: null,
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.click(screen.getByRole("button", { name: "Summarize" }));
    expect(await screen.findByText("Network down")).toBeInTheDocument();
  });

  it("falls back to static mention options when profile search fails", async () => {
    const profilesSearch = vi.fn().mockRejectedValue(new Error("search failed"));
    const client = createMockCogniteClient({
      profiles: { search: profilesSearch } as unknown as typeof client.profiles,
    });
    const user = userEvent.setup();

    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump"
        sdk={client}
      />,
      { mockClient: client }
    );

    const textarea = screen.getByPlaceholderText("Write a comment… (@ to mention)");
    await user.type(textarea, "@al");
    await waitFor(() => expect(profilesSearch).toHaveBeenCalled());
    expect(await screen.findByText("Alice")).toBeInTheDocument();
  }, 10000);

  it("calls onWidthChange when drawer resize handle is dragged", () => {
    const onWidthChange = vi.fn();
    renderWithProviders(
      <ShapeCommentPanel {...defaultProps} width={500} onWidthChange={onWidthChange} />,
      { mockClient: createMockCogniteClient() }
    );

    const handle = document.querySelector('[style*="col-resize"]') as HTMLElement;
    expect(handle).toBeTruthy();
    handle.dispatchEvent(new MouseEvent("mousedown", { bubbles: true, clientX: 100, button: 0 }));
    document.dispatchEvent(new MouseEvent("mousemove", { bubbles: true, clientX: 80 }));
    document.dispatchEvent(new MouseEvent("mouseup", { bubbles: true }));

    expect(onWidthChange).toHaveBeenCalled();
  });

  it("posts a shape comment from shape composer", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump 101"
      />,
      { mockClient: createMockCogniteClient() }
    );

    await user.type(screen.getByPlaceholderText("Write a comment… (@ to mention)"), "Shape note");
    await user.click(screen.getByRole("button", { name: "Post" }));

    await waitFor(() => {
      expect(mockSaveMutateAsync).toHaveBeenCalledWith(
        expect.objectContaining({
          shapeId: "shape-1",
          text: "Shape note",
        })
      );
    });
    expect(mockRefetch).toHaveBeenCalled();
  });

  it("shows hub subtitle for blueprint-only open threads", () => {
    const commentsByShapeId = new Map<string, BlueprintComment[]>([
      [
        BLUEPRINT_LEVEL_COMMENT_MAP_KEY,
        [
          makeBlueprintComment({
            externalId: "hub-only",
            text: "Blueprint note",
            parentCommentExternalId: null,
            resolved: false,
          }),
        ],
      ],
    ]);
    renderWithProviders(
      <ShapeCommentPanel {...defaultProps} commentsByShapeId={commentsByShapeId} />,
      {
        mockClient: createMockCogniteClient(),
      }
    );
    expect(screen.getByText("1 open thread")).toBeInTheDocument();
  });

  it("inserts mention from static autocomplete with keyboard", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump"
        mentionOptions={[
          { email: "bob@test.com", displayName: "Bob" },
          { email: "alice@example.com", displayName: "Alice" },
        ]}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const textarea = screen.getByPlaceholderText("Write a comment… (@ to mention)");
    await user.type(textarea, "@bo");
    expect(await screen.findByText("Bob")).toBeInTheDocument();

    await user.keyboard("{ArrowDown}{Enter}");
    expect(textarea).toHaveValue("@bob@test.com ");
  });

  it("closes mention suggestions on Escape", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <ShapeCommentPanel
        {...defaultProps}
        panelView="shape"
        shapeId="shape-1"
        resourceLabel="Pump"
        mentionOptions={[{ email: "bob@test.com", displayName: "Bob" }]}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const textarea = screen.getByPlaceholderText("Write a comment… (@ to mention)");
    await user.type(textarea, "@bo");
    expect(await screen.findByText("Bob")).toBeInTheDocument();
    await user.keyboard("{Escape}");
    expect(screen.queryByText("Bob")).not.toBeInTheDocument();
  });

  it("posts reply with extracted mention emails", async () => {
    blueprintRows = [
      makeBlueprintComment({
        externalId: "root-1",
        text: "Root",
        parentCommentExternalId: null,
      }),
    ];
    const user = userEvent.setup();
    renderWithProviders(<ShapeCommentPanel {...defaultProps} />, {
      mockClient: createMockCogniteClient(),
    });

    await user.click(screen.getByRole("button", { name: "Reply" }));
    await user.type(
      screen.getByPlaceholderText("Write a general comment… (@ to mention)"),
      "Ping @alice@example.com"
    );
    await user.click(screen.getByRole("button", { name: "Post" }));

    await waitFor(() => {
      expect(mockSaveMutateAsync).toHaveBeenCalledWith(
        expect.objectContaining({
          parentCommentExternalId: "root-1",
          mentionedEmails: ["alice@example.com"],
        })
      );
    });
  });
});
