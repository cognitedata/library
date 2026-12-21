import {
  ShapeCommentPanel,
  accessRightsToMentionOptions,
  renderCommentText,
} from "@/Blueprint/components/ShapeCommentPanel/ShapeCommentPanel";
import type { BlueprintComment } from "@/Blueprint/typings";
import { makeBlueprintComment } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { beforeEach, describe, expect, it, vi } from "vitest";

let blueprintRows: BlueprintComment[] = [];
let shapeRows: BlueprintComment[] = [];

vi.mock("@/Blueprint/hooks/useQuery/useShapeCommentsQuery", () => ({
  useShapeCommentsQuery: (_bpId: string, shapeId: string | null, enabled: boolean) => {
    if (!enabled) return { data: [], isLoading: false, refetch: vi.fn() };
    return shapeId == null
      ? { data: blueprintRows, isLoading: false, refetch: vi.fn() }
      : { data: shapeRows, isLoading: false, refetch: vi.fn() };
  },
}));
vi.mock("@/Blueprint/hooks/useMutation/useSaveBlueprintCommentMutation", () => ({
  useSaveBlueprintCommentMutation: () => ({ mutateAsync: vi.fn(), isPending: false }),
}));
vi.mock("@/Blueprint/hooks/useMutation/useResolveBlueprintCommentMutation", () => ({
  useResolveBlueprintCommentMutation: () => ({ mutate: vi.fn(), isPending: false }),
}));
vi.mock("@/Blueprint/hooks/useShapeResourceDescription", () => ({
  useShapeResourceDescription: () => ({
    context: { name: "Pump" },
    description: "",
    loading: false,
  }),
}));
vi.mock("@/Blueprint/providers/BlueprintAgentChatContext", () => ({
  useBlueprintAgentChat: () => ({
    progress: null,
    createSession: () => ({ sendRawMessage: vi.fn() }),
  }),
}));
vi.mock("@/Blueprint/agent/agent-availability-context", () => ({
  useBlueprintAgentId: () => "blueprint-agent",
}));

describe("ShapeCommentPanel helpers and rendering", () => {
  beforeEach(() => {
    blueprintRows = [];
    shapeRows = [];
  });

  it("renderCommentText highlights email mentions and preserves plain text", () => {
    const profileMap = new Map([["alice@example.com", "Alice"]]);
    renderWithProviders(
      <span>{renderCommentText("Ping @alice@example.com please", profileMap)}</span>,
      {
        mockClient: createMockCogniteClient(),
      }
    );
    expect(screen.getByText("@Alice")).toBeInTheDocument();
  });

  it("accessRightsToMentionOptions dedupes emails and sorts by display name", () => {
    const options = accessRightsToMentionOptions([
      { email: "bob@test.com", name: "Bob", access: "READ" },
      { email: "alice@test.com", name: "Alice", access: "WRITE" },
      { email: "bob@test.com", name: "Bob Duplicate", access: "WRITE" },
    ]);
    expect(options.map((o) => o.email)).toEqual(["alice@test.com", "bob@test.com"]);
  });

  it("renders open blueprint comments in hub view", () => {
    blueprintRows = [makeBlueprintComment({ externalId: "c1", text: "Check pump seal" })];
    renderWithProviders(
      <ShapeCommentPanel
        blueprintExternalId="bp-1"
        shapeId={null}
        panelView="hub"
        open
        onClose={vi.fn()}
        mentionOptions={[{ email: "alice@example.com", displayName: "Alice" }]}
        blueprintName="Plant A"
        commentsByShapeId={new Map()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Check pump seal")).toBeInTheDocument();
  });
});
