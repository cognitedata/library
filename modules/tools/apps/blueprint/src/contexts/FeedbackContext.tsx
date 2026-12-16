import { useServiceContext } from "@/Blueprint/providers/service-context";
import type { User } from "@/Blueprint/typings";
import { insertFeedbackRow } from "@/services/feedback.service";
import type { FeedbackSubmission } from "@/types/feedback";
import type { FC, ReactNode } from "react";
import { createContext, useCallback, useContext, useMemo } from "react";

export type FeedbackContextValue = {
  submitFeedback: (submission: FeedbackSubmission, user: User) => Promise<void>;
};

const FeedbackContext = createContext<FeedbackContextValue | undefined>(undefined);

export const FeedbackProvider: FC<{ children: ReactNode }> = ({ children }) => {
  const { client } = useServiceContext();

  const submitFeedback = useCallback(
    async (submission: FeedbackSubmission, user: User) => {
      await insertFeedbackRow(client, submission, user);
    },
    [client]
  );

  const value = useMemo(() => ({ submitFeedback }), [submitFeedback]);

  return <FeedbackContext.Provider value={value}>{children}</FeedbackContext.Provider>;
};

export function useFeedback(): FeedbackContextValue {
  const ctx = useContext(FeedbackContext);
  if (!ctx) {
    throw new Error("useFeedback must be used within FeedbackProvider");
  }
  return ctx;
}
