import type { User } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { FEEDBACK_RAW_DATABASE, FEEDBACK_RAW_TABLE, insertFeedbackRow } from "./feedback.service";

// Pins generated IDs so assertions are deterministic.
vi.mock("uuid", () => ({
  v4: () => "fixed-row-key",
}));

function baseUser(overrides: Partial<User> = {}): User {
  return {
    email: "user@test.com",
    uid: "uid-42",
    role: "editor",
    ...overrides,
  };
}

describe("feedback.service", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  describe("insertFeedbackRow", () => {
    it("inserts a row with user and submission fields", async () => {
      const insertRows = vi.fn().mockResolvedValue({});
      const client = createMockCogniteClient({
        raw: { insertRows } as unknown as CogniteClient["raw"],
      });

      const submission = { type: "bug" as const, feedback: "Button stuck" };
      await insertFeedbackRow(client, submission, baseUser());

      expect(insertRows).toHaveBeenCalledWith(
        FEEDBACK_RAW_DATABASE,
        FEEDBACK_RAW_TABLE,
        [
          {
            key: "fixed-row-key",
            columns: {
              timestamp: expect.any(String),
              type: "bug",
              feedback: "Button stuck",
              userEmail: "user@test.com",
              userId: "uid-42",
              userRole: "editor",
            },
          },
        ],
        true
      );
    });

    it("falls back to email for userId when uid is absent", async () => {
      const insertRows = vi.fn().mockResolvedValue({});
      const client = createMockCogniteClient({
        raw: { insertRows } as unknown as CogniteClient["raw"],
      });

      await insertFeedbackRow(
        client,
        { type: "feature", feedback: "Dark mode" },
        baseUser({ uid: undefined })
      );

      const columns = insertRows.mock.calls[0]?.[2]?.[0]?.columns;
      expect(columns?.userId).toBe("user@test.com");
    });

    it("rethrows insert errors after logging requestId when present", async () => {
      const insertError = Object.assign(new Error("insert failed"), { requestId: "req-99" });
      const insertRows = vi.fn().mockRejectedValue(insertError);
      const client = createMockCogniteClient({
        raw: { insertRows } as unknown as CogniteClient["raw"],
      });

      await expect(
        insertFeedbackRow(client, { type: "other", feedback: "x" }, baseUser())
      ).rejects.toThrow("insert failed");
    });

    it("rethrows insert errors when requestId is absent", async () => {
      const insertRows = vi.fn().mockRejectedValue(new Error("raw down"));
      const client = createMockCogniteClient({
        raw: { insertRows } as unknown as CogniteClient["raw"],
      });

      await expect(
        insertFeedbackRow(client, { type: "other", feedback: "x" }, baseUser())
      ).rejects.toThrow("raw down");
    });
  });
});
