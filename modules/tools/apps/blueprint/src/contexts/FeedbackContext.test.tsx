import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { User } from "@/Blueprint/typings";
import { FeedbackProvider, useFeedback } from "@/contexts/FeedbackContext";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// Collaborator is a static service module; stubbed to spy on feedback submission without CDF calls.
vi.mock("@/services/feedback.service", () => ({
  insertFeedbackRow: vi.fn(),
}));

import { insertFeedbackRow } from "@/services/feedback.service";

function createWrapper(client: CogniteClient) {
  return function Wrapper({ children }: { children: ReactNode }) {
    return (
      <ServiceContext.Provider
        value={{
          client,
          user: undefined,
          blueprintService: undefined,
          dmsService: BlueprintDMSService as IBlueprintDMSServiceStatic,
        }}
      >
        <FeedbackProvider>{children}</FeedbackProvider>
      </ServiceContext.Provider>
    );
  };
}

describe("FeedbackContext", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("submitFeedback delegates to insertFeedbackRow", async () => {
    vi.mocked(insertFeedbackRow).mockResolvedValue(undefined);
    const client = createMockCogniteClient();
    const user: User = { email: "u@test.com", uid: "uid-1", role: "editor" };
    const submission = { type: "other" as const, feedback: "Great app" };

    const { result } = renderHook(() => useFeedback(), {
      wrapper: createWrapper(client),
    });

    await result.current.submitFeedback(submission, user);

    expect(insertFeedbackRow).toHaveBeenCalledWith(client, submission, user);
  });

  it("throws when useFeedback is used outside FeedbackProvider", () => {
    expect(() => renderHook(() => useFeedback())).toThrow(
      "useFeedback must be used within FeedbackProvider"
    );
  });
});
