import { Button } from "@cognite/cogs.js";
import type { ReactNode } from "react";

export type CommentComposerProps = {
  canComment: boolean;
  heading?: string;
  replyParentId: string | null;
  onCancelReply: () => void;
  hasMentionOptions: boolean;
  textareaId: string;
  label: string;
  textarea: ReactNode;
  isPending: boolean;
  submitDisabled: boolean;
  onSubmit: () => void;
};

export function CommentComposer({
  canComment,
  heading,
  replyParentId,
  onCancelReply,
  hasMentionOptions,
  textareaId,
  label,
  textarea,
  isPending,
  submitDisabled,
  onSubmit,
}: CommentComposerProps) {
  return (
    <div className="flex shrink-0 flex-col gap-2 border-t border-gray-200 pt-3">
      {!canComment ? (
        <p className="m-0 text-[13px] text-gray-500">
          You don&apos;t have access to comment on this blueprint.
        </p>
      ) : (
        <>
          {heading ? <div className="text-xs font-semibold text-gray-700">{heading}</div> : null}
          {replyParentId && (
            <div className="text-xs text-gray-700">
              Replying to thread —{" "}
              <button
                type="button"
                className="cursor-pointer border-0 bg-transparent p-0 text-xs text-emerald-600 underline"
                onClick={onCancelReply}
              >
                cancel
              </button>
            </div>
          )}
          {hasMentionOptions && (
            <div className="text-[11px] text-gray-400">
              Type <span className="font-semibold text-emerald-600">@</span> to mention a
              collaborator
            </div>
          )}
          <label htmlFor={textareaId} className="sr-only">
            {label}
          </label>
          {textarea}
          <Button
            type="primary"
            loading={isPending}
            busyLabel="Posting…"
            disabled={submitDisabled}
            onClick={onSubmit}
          >
            Post
          </Button>
        </>
      )}
    </div>
  );
}
