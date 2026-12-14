import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { useToast } from "@/components/Toast/ToastProvider";
import { useFeedback } from "@/contexts/FeedbackContext";
import type { FeedbackType } from "@/types/feedback";
import { Button, Flex, Modal, Select } from "@cognite/cogs.js";
import type { FC } from "react";
import { useCallback, useEffect, useMemo, useState } from "react";

const FEEDBACK_MAX_LENGTH = 5000;

const PLACEHOLDER_OPTION = { label: "Select type...", value: "" };

const TYPE_OPTIONS: { label: string; value: FeedbackType }[] = [
  { label: "Bug Report", value: "bug" },
  { label: "Feature Request", value: "feature" },
  { label: "Other", value: "other" },
];

export type FeedbackModalProps = {
  visible: boolean;
  onClose: () => void;
};

export const FeedbackModal: FC<FeedbackModalProps> = ({ visible, onClose }) => {
  const { user } = useServiceContext();
  const { submitFeedback } = useFeedback();
  const { showToast } = useToast();

  const [feedbackType, setFeedbackType] = useState<FeedbackType | null>(null);
  const [feedbackText, setFeedbackText] = useState("");
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    if (visible) {
      setFeedbackType(null);
      setFeedbackText("");
      setSubmitting(false);
    }
  }, [visible]);

  const selectValue = useMemo(() => {
    if (!feedbackType) {
      return PLACEHOLDER_OPTION;
    }
    const opt = TYPE_OPTIONS.find((o) => o.value === feedbackType)!;
    return { label: opt.label, value: opt.value };
  }, [feedbackType]);

  const selectOptions = useMemo(() => [PLACEHOLDER_OPTION, ...TYPE_OPTIONS], []);

  const canSubmit = Boolean(
    user &&
      feedbackType &&
      feedbackText.trim().length > 0 &&
      feedbackText.length <= FEEDBACK_MAX_LENGTH &&
      !submitting
  );

  const handleClose = useCallback(() => {
    if (!submitting) {
      onClose();
    }
  }, [onClose, submitting]);

  const handleSubmit = useCallback(async () => {
    if (!user || !feedbackType || !feedbackText.trim()) return;

    setSubmitting(true);
    try {
      await submitFeedback({ type: feedbackType, feedback: feedbackText.trim() }, user);
      showToast({
        title: "Feedback submitted",
        message: "Thank you for your feedback.",
        variant: "success",
        duration: 4000,
      });
      setFeedbackType(null);
      setFeedbackText("");
      onClose();
    } catch {
      showToast({
        title: "Could not submit feedback",
        message: "Please try again. If the problem persists, contact your administrator.",
        variant: "error",
        duration: 8000,
      });
    } finally {
      setSubmitting(false);
    }
  }, [user, feedbackType, feedbackText, submitFeedback, showToast, onClose]);

  return (
    <Modal
      visible={visible}
      title="Submit Feedback"
      onCancel={handleClose}
      width={520}
      footer={[
        <Button key="cancel" type="ghost" disabled={submitting} onClick={handleClose}>
          Cancel
        </Button>,
        <Button
          key="submit"
          type="primary"
          loading={submitting}
          busyLabel="Submitting…"
          disabled={!canSubmit}
          onClick={() => void handleSubmit()}
        >
          Submit
        </Button>,
      ]}
    >
      <Flex direction="column" gap={16} style={{ minWidth: 0 }}>
        {!user ? (
          <p style={{ margin: 0, fontSize: 13, color: "#92400e" }}>
            Signing in… Submit will be available once your session is ready.
          </p>
        ) : null}

        <div style={{ width: "100%", minWidth: 0 }}>
          <label
            htmlFor="feedback-type-select"
            style={{ display: "block", fontSize: 13, fontWeight: 600, marginBottom: 6 }}
          >
            Feedback type
          </label>
          <Select<string>
            style={{ width: "100%" }}
            value={selectValue}
            options={selectOptions}
            onChange={(opt: { label: string; value: string } | null) => {
              const v = opt?.value ?? "";
              if (v === "") {
                setFeedbackType(null);
              } else {
                setFeedbackType(v as FeedbackType);
              }
            }}
            disabled={submitting || !user}
            inputId="feedback-type-select"
          />
        </div>

        <div style={{ width: "100%", minWidth: 0 }}>
          <label
            htmlFor="feedback-text"
            style={{ display: "block", fontSize: 13, fontWeight: 600, marginBottom: 6 }}
          >
            Your feedback <span style={{ color: "#dc2626" }}>*</span>
          </label>
          <textarea
            id="feedback-text"
            rows={6}
            maxLength={FEEDBACK_MAX_LENGTH}
            value={feedbackText}
            disabled={submitting || !user}
            onChange={(e) => setFeedbackText(e.target.value)}
            placeholder="Please describe your feedback..."
            style={{
              width: "100%",
              boxSizing: "border-box",
              padding: 10,
              fontSize: 14,
              borderRadius: 4,
              border: "1px solid #d1d5db",
              resize: "vertical",
              minHeight: 120,
              fontFamily: "inherit",
            }}
          />
          <div style={{ fontSize: 12, color: "#6b7280", marginTop: 4 }}>
            {feedbackText.length} / {FEEDBACK_MAX_LENGTH}
          </div>
        </div>
      </Flex>
    </Modal>
  );
};
