import type { User } from "@/Blueprint/typings";
import type { FeedbackSubmission } from "@/types/feedback";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";
import { v4 as uuidv4 } from "uuid";

const log = createLogger("feedback-service");

/** CDF Raw database and table for in-app feedback (per product spec). */
export const FEEDBACK_RAW_DATABASE = "db_blueprint_feedback";
export const FEEDBACK_RAW_TABLE = "tbl_blueprint_feedback";

/**
 * Inserts one feedback row. `ensureParent` creates the Raw database and table on the first submit.
 */
export async function insertFeedbackRow(
  client: CogniteClient,
  submission: FeedbackSubmission,
  user: User
): Promise<void> {
  const rowKey = uuidv4();
  const timestamp = new Date().toISOString();

  try {
    await client.raw.insertRows(
      FEEDBACK_RAW_DATABASE,
      FEEDBACK_RAW_TABLE,
      [
        {
          key: rowKey,
          columns: {
            timestamp,
            type: submission.type,
            feedback: submission.feedback,
            userEmail: user.email ?? "",
            userId: String(user.uid ?? user.email ?? ""),
            userRole: user.role,
          },
        },
      ],
      true
    );
  } catch (error) {
    const reqId =
      error != null && typeof error === "object" && "requestId" in error
        ? String((error as { requestId?: unknown }).requestId ?? "")
        : "";
    log.error("Raw insert failed", error, reqId ? { requestId: reqId } : undefined);
    throw error;
  }
}
