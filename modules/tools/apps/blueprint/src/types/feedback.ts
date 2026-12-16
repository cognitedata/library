export type FeedbackType = "bug" | "feature" | "other";

export interface FeedbackSubmission {
  type: FeedbackType;
  feedback: string;
}

export interface FeedbackRow {
  timestamp: string;
  type: FeedbackType;
  feedback: string;
  userEmail: string;
  userId: string;
  userRole: "viewer" | "editor" | "superuser";
}
