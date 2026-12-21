import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useResolveBlueprintCommentMutation } from "@/Blueprint/hooks/useMutation/useResolveBlueprintCommentMutation";
import { useSaveBlueprintCommentMutation } from "@/Blueprint/hooks/useMutation/useSaveBlueprintCommentMutation";
import { useShapeCommentsQuery } from "@/Blueprint/hooks/useQuery/useShapeCommentsQuery";
import { useShapeResourceDescription } from "@/Blueprint/hooks/useShapeResourceDescription";
import { useBlueprintAgentChat } from "@/Blueprint/providers/BlueprintAgentChatContext";
import type { AccessRight, BlueprintComment } from "@/Blueprint/typings";
import {
  COMMENT_THREAD_SUMMARIZE_INSTRUCTION,
  flattenCommentThreadForSummarize,
} from "@/Blueprint/utils/commentThreadSummarize";
import { MessageResponse } from "@/components/markdown/MessageResponse";
import type { CogniteOrnate } from "@/ornate";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY, markShapeSeen } from "@/utils/commentReadState";
import { Button, Drawer, Tooltip } from "@cognite/cogs.js";
import type { CogniteClient } from "@cognite/sdk";
import { type KeyboardEvent, type ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { AuthorLine } from "./AuthorLine";
import { CommentComposer } from "./CommentComposer";
import { CommentThread } from "./CommentThread";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function extractMentionEmails(text: string): string[] {
  const re = /@([\w.+-]+@[\w.-]+\.\w+)/g;
  const out = new Set<string>();
  for (const m of text.matchAll(re)) {
    out.add(m[1].toLowerCase());
  }
  return [...out];
}

/**
 * Split a comment body into plain-text segments and @email tokens so
 * mention tokens can be highlighted inline. When `profileMap` is set, full
 * email tokens render as @DisplayName in the pill.
 */
export function renderCommentText(text: string, profileMap?: Map<string, string>): ReactNode[] {
  const parts = text.split(/(@@?[\w.+-]+(?:@[\w.-]+\.\w+)?)/g);
  return parts.map((part, i) => {
    if (/^@[\w.+-]+@[\w.-]+\.\w+$/.test(part)) {
      const emailLower = part.slice(1).toLowerCase();
      const display = profileMap?.get(emailLower);
      const label = display ? `@${display}` : part;
      return (
        <span
          key={`mention-email|${parts.slice(0, i + 1).join("|")}`}
          className="inline-block rounded bg-emerald-100 px-[5px] py-px text-xs font-medium leading-[1.5] text-emerald-800"
        >
          {label}
        </span>
      );
    }
    if (/^@@?[\w.+-]+$/.test(part)) {
      return (
        <span
          key={`mention-partial|${parts.slice(0, i + 1).join("|")}`}
          className="inline-block rounded bg-emerald-50 px-[5px] py-px text-xs font-medium leading-[1.5] text-emerald-600"
        >
          {part}
        </span>
      );
    }
    return <span key={parts.slice(0, i + 1).join("|")}>{part}</span>;
  });
}

// ---------------------------------------------------------------------------
// MentionTextarea — textarea with @ autocomplete dropdown
// ---------------------------------------------------------------------------

export type MentionOption = { email: string; displayName: string };

type MentionTextareaProps = {
  id?: string;
  value: string;
  onChange: (val: string) => void;
  mentionOptions: MentionOption[];
  placeholder?: string;
  sdk?: CogniteClient | null;
};

function MentionTextarea({
  id,
  value,
  onChange,
  mentionOptions,
  placeholder,
  sdk,
}: MentionTextareaProps) {
  const ref = useRef<HTMLTextAreaElement>(null);
  const [suggestions, setSuggestions] = useState<MentionOption[]>([]);
  const [selectedIdx, setSelectedIdx] = useState(0);
  const atPosRef = useRef<number>(-1);
  /** Browser timers return `number`; Node typings use `Timeout` — use explicit number for `window.setTimeout`. */
  const searchTimerRef = useRef<number | null>(null);
  const searchSeqRef = useRef(0);
  const mentionOptionsRef = useRef(mentionOptions);
  mentionOptionsRef.current = mentionOptions;

  useEffect(
    () => () => {
      if (searchTimerRef.current) {
        clearTimeout(searchTimerRef.current);
        searchTimerRef.current = null;
      }
    },
    []
  );

  const closeSuggestions = () => {
    if (searchTimerRef.current) {
      clearTimeout(searchTimerRef.current);
      searchTimerRef.current = null;
    }
    setSuggestions([]);
    setSelectedIdx(0);
    atPosRef.current = -1;
  };

  const applyStaticFilter = (qLower: string) => {
    const opts = mentionOptionsRef.current;
    if (!qLower) return opts.slice(0, 8);
    return opts
      .filter(
        (o) =>
          o.displayName.toLowerCase().includes(qLower) || o.email.toLowerCase().includes(qLower)
      )
      .slice(0, 8);
  };

  const handleChange = (newVal: string) => {
    onChange(newVal);
    const ta = ref.current;
    if (!ta) return;
    const cursor = ta.selectionStart ?? newVal.length;
    let i = cursor - 1;
    while (i >= 0 && newVal[i] !== "@" && newVal[i] !== " " && newVal[i] !== "\n") i--;
    if (i >= 0 && newVal[i] === "@") {
      const query = newVal.slice(i + 1, cursor);
      const qLower = query.toLowerCase();
      atPosRef.current = i;

      if (searchTimerRef.current) {
        clearTimeout(searchTimerRef.current);
        searchTimerRef.current = null;
      }

      if (sdk && query.length >= 1) {
        searchSeqRef.current += 1;
        const seq = searchSeqRef.current;
        searchTimerRef.current = window.setTimeout(() => {
          void (async () => {
            try {
              const results = await sdk.profiles.search({ search: { name: query }, limit: 8 });
              if (searchSeqRef.current !== seq) return;
              setSuggestions(
                results.map((p) => ({
                  email: p.email?.trim() ? p.email.trim().toLowerCase() : p.userIdentifier,
                  displayName: p.displayName?.trim() || p.email || p.userIdentifier,
                }))
              );
              setSelectedIdx(0);
            } catch {
              if (searchSeqRef.current !== seq) return;
              setSuggestions(applyStaticFilter(qLower));
              setSelectedIdx(0);
            }
          })();
        }, 300);
      } else {
        setSuggestions(applyStaticFilter(qLower));
        setSelectedIdx(0);
      }
    } else {
      closeSuggestions();
    }
  };

  const insertSuggestion = (opt: MentionOption) => {
    const ta = ref.current;
    if (!ta || atPosRef.current < 0) return;
    const cursor = ta.selectionStart ?? value.length;
    const before = value.slice(0, atPosRef.current);
    const after = value.slice(cursor);
    const email = opt.email;
    const next = `${before}@${email} ${after}`;
    onChange(next);
    closeSuggestions();
    // Restore focus and move cursor after the inserted mention
    setTimeout(() => {
      ta.focus();
      const pos = before.length + email.length + 2; // '@' + email + ' '
      ta.setSelectionRange(pos, pos);
    }, 0);
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (suggestions.length === 0) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setSelectedIdx((i) => Math.min(i + 1, suggestions.length - 1));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setSelectedIdx((i) => Math.max(i - 1, 0));
    } else if (e.key === "Enter" || e.key === "Tab") {
      e.preventDefault();
      insertSuggestion(suggestions[selectedIdx]);
    } else if (e.key === "Escape") {
      closeSuggestions();
    }
  };

  return (
    <div className="relative">
      <textarea
        ref={ref}
        id={id}
        className="box-border min-h-[88px] w-full resize-y rounded-md border border-gray-300 px-2.5 py-2 font-[inherit] text-[13px] leading-[1.5] text-gray-900 outline-none focus:border-emerald-600"
        placeholder={placeholder}
        value={value}
        onChange={(e) => handleChange(e.target.value)}
        onKeyDown={handleKeyDown}
        onBlur={() => {
          // Delay so click on suggestion registers before blur hides it
          setTimeout(closeSuggestions, 150);
        }}
      />
      {suggestions.length > 0 && (
        <div className="absolute right-0 bottom-[calc(100%+4px)] left-0 z-[100] overflow-hidden rounded-md border border-gray-300 bg-white shadow-[0_4px_12px_rgba(0,0,0,0.10)]">
          {suggestions.map((opt, idx) => (
            <button
              key={`${opt.email}|${idx}`}
              type="button"
              onMouseDown={(e) => {
                e.preventDefault(); // prevent textarea blur before click fires
                insertSuggestion(opt);
              }}
              className={`block w-full cursor-pointer border-0 px-3 py-[7px] text-left text-xs text-gray-900 ${
                idx === selectedIdx ? "bg-emerald-50" : "bg-transparent"
              } ${idx < suggestions.length - 1 ? "border-b border-gray-100" : ""}`}
              onMouseEnter={() => setSelectedIdx(idx)}
            >
              <span className="mr-0.5 font-medium text-emerald-600">@</span>
              {opt.displayName}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

// ---------------------------------------------------------------------------
// CommentBody — renders text with @mention highlighting
// ---------------------------------------------------------------------------

function CommentBody({
  text,
  profileMap,
  className = "my-2",
}: {
  text: string;
  profileMap?: Map<string, string>;
  className?: string;
}) {
  return (
    <p className={`whitespace-pre-wrap text-[13px] leading-[1.5] text-gray-800 ${className}`}>
      {renderCommentText(text, profileMap)}
    </p>
  );
}

// ---------------------------------------------------------------------------
// Main panel
// ---------------------------------------------------------------------------

export type ShapeCommentPanelProps = {
  /** Resolved from canvas shape (file name, asset/TS name, text snippet, …). */
  resourceLabel?: string | null;
  blueprintExternalId: string;
  /** Canvas shape id for thread detail; null when `panelView` is `"hub"`. */
  shapeId: string | null;
  /** Hub = thread index + blueprint-wide composer; shape = single-shape thread. */
  panelView: "hub" | "shape";
  /** Open threads by shape (from `useBlueprintCommentsQuery`); required when `panelView === "hub"`. */
  commentsByShapeId?: Map<string, BlueprintComment[]>;
  blueprintName?: string;
  /** Label for a shape id in the hub thread list (and blueprint bucket title). */
  getThreadResourceLabel?: (shapeId: string) => string;
  /** From shape thread detail, return to the hub view. */
  onNavigateToHub?: () => void;
  /** From hub thread list, open a shape's thread. */
  onSelectShapeThread?: (shapeId: string) => void;
  open: boolean;
  onClose: () => void;
  mentionOptions: MentionOption[];
  /** When false, compose UI is read-only (no blueprint access). Defaults true. */
  canComment?: boolean;
  ornateShapes?: unknown[];
  ornateViewer?: CogniteOrnate | null;
  sdk?: CogniteClient | null;
  /** Email (lowercase) → display name from `profiles.list`; drives mention pill labels. */
  profileMap?: Map<string, string>;
  /** Bumps when canvas/Konva updates so resource attrs match live stage. */
  ornateShapesGeneration?: number;
  /** Drawer width in pixels. Defaults to 500. */
  width?: number;
  /** Callback when user resizes drawer. */
  onWidthChange?: (width: number) => void;
};

export function ShapeCommentPanel({
  resourceLabel,
  blueprintExternalId,
  shapeId,
  panelView,
  commentsByShapeId,
  blueprintName,
  getThreadResourceLabel,
  onNavigateToHub,
  onSelectShapeThread,
  open,
  onClose,
  mentionOptions,
  canComment = true,
  ornateShapes,
  ornateViewer,
  sdk,
  profileMap,
  ornateShapesGeneration,
  width = 500,
  onWidthChange,
}: ShapeCommentPanelProps) {
  const chat = useBlueprintAgentChat();
  const blueprintAgentId = useBlueprintAgentId();
  const isHub = panelView === "hub";
  const {
    context: resourceContext,
    description: resourceDescription,
    loading: resourceDescLoading,
  } = useShapeResourceDescription({
    open: open && !isHub,
    shapeId,
    ornateShapes,
    ornate: ornateViewer,
    sdk,
    ornateGeneration: ornateShapesGeneration,
  });

  const [summaryText, setSummaryText] = useState<string | null>(null);
  const [summarizeError, setSummarizeError] = useState<string | null>(null);
  const [summarizing, setSummarizing] = useState(false);

  const enabled = open && Boolean(blueprintExternalId);
  const blueprintQueryEnabled = enabled && isHub;
  const shapeQueryEnabled = enabled && !isHub && shapeId != null;

  const {
    data: blueprintRows = [],
    isLoading: blueprintThreadLoading,
    refetch: refetchBlueprintThread,
  } = useShapeCommentsQuery(blueprintExternalId, null, blueprintQueryEnabled);
  const {
    data: rows = [],
    isLoading,
    refetch,
  } = useShapeCommentsQuery(blueprintExternalId, shapeId, shapeQueryEnabled);

  const saveMu = useSaveBlueprintCommentMutation(blueprintExternalId);
  const resolveMu = useResolveBlueprintCommentMutation(blueprintExternalId);

  const [draft, setDraft] = useState("");
  const [replyParentId, setReplyParentId] = useState<string | null>(null);

  const shapeThreads = useMemo(() => {
    if (!isHub || !commentsByShapeId) return [];
    const threads: Array<{ shapeId: string; count: number; latest: BlueprintComment }> = [];
    commentsByShapeId.forEach((comments, sid) => {
      if (sid === BLUEPRINT_LEVEL_COMMENT_MAP_KEY) return;
      const openRoots = comments.filter((c) => !c.resolved && !c.parentCommentExternalId);
      if (openRoots.length === 0) return;
      const latest = [...openRoots].sort(
        (a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime()
      )[0];
      threads.push({ shapeId: sid, count: openRoots.length, latest });
    });
    threads.sort(
      (a, b) => new Date(b.latest.createdAt).getTime() - new Date(a.latest.createdAt).getTime()
    );
    return threads;
  }, [isHub, commentsByShapeId]);

  const hubSubtitle = useMemo(() => {
    if (!isHub || !commentsByShapeId) return "";
    let total = 0;
    commentsByShapeId.forEach((comments) => {
      total += comments.filter((c) => !c.resolved && !c.parentCommentExternalId).length;
    });
    const shapeCount = shapeThreads.length;
    if (total === 0) return "No open comments";
    return `${total} open thread${total !== 1 ? "s" : ""}${shapeCount > 0 ? ` across ${shapeCount} shape${shapeCount !== 1 ? "s" : ""}` : ""}`;
  }, [isHub, commentsByShapeId, shapeThreads.length]);

  useEffect(() => {
    if (!open || !blueprintExternalId) return;
    if (isHub) {
      void refetchBlueprintThread();
    } else if (shapeId) {
      markShapeSeen(blueprintExternalId, shapeId, Date.now());
      void refetch();
    }
  }, [open, blueprintExternalId, isHub, shapeId, refetch, refetchBlueprintThread]);

  useEffect(() => {
    if (!open) {
      setDraft("");
      setReplyParentId(null);
      setSummaryText(null);
      setSummarizeError(null);
    }
  }, [open]);

  useEffect(() => {
    setSummaryText(null);
    setSummarizeError(null);
  }, [shapeId, isHub]);

  const threadRows = isHub ? blueprintRows : rows;

  const { roots, repliesByParent } = useMemo(() => {
    const rts: BlueprintComment[] = [];
    const repliesByParent = new Map<string, BlueprintComment[]>();
    for (const c of threadRows) {
      if (!c.parentCommentExternalId) {
        rts.push(c);
      } else {
        const pid = c.parentCommentExternalId;
        const arr = repliesByParent.get(pid) ?? [];
        arr.push(c);
        repliesByParent.set(pid, arr);
      }
    }
    rts.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
    repliesByParent.forEach((arr) => {
      arr.sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
    });
    return { roots: rts, repliesByParent };
  }, [threadRows]);

  const handleSubmit = async () => {
    const text = draft.trim();
    if (!text || !canComment) return;
    const mentionedEmails = extractMentionEmails(text);
    const targetShapeId = isHub ? null : shapeId;
    await saveMu.mutateAsync({
      shapeId: targetShapeId,
      parentCommentExternalId: replyParentId,
      text,
      mentionedEmails,
    });
    setDraft("");
    setReplyParentId(null);
    if (isHub) void refetchBlueprintThread();
  };

  const displayName = isHub
    ? blueprintName?.trim() || "This blueprint"
    : (resourceLabel && resourceLabel.trim().length > 0
        ? resourceLabel.trim()
        : resourceContext.name.trim()) || "Comments";
  const threadTitle = isHub
    ? blueprintName?.trim()
      ? `Comments — ${blueprintName.trim()}`
      : "Comments"
    : displayName !== "Comments"
      ? `Comments — ${displayName}`
      : "Comments";

  const agentAvailable = Boolean(blueprintAgentId);
  const summarizeDisabled = isHub || !agentAvailable || roots.length === 0 || summarizing;

  const handleSummarize = async () => {
    if (summarizeDisabled) return;
    setSummarizeError(null);
    setSummarizing(true);
    try {
      const flat = flattenCommentThreadForSummarize(
        roots,
        repliesByParent,
        displayName !== "Comments" ? displayName : undefined
      );
      const prompt = `${COMMENT_THREAD_SUMMARIZE_INSTRUCTION}${flat}`;
      const session = chat.createSession([]);
      const result = await session.sendRawMessage(prompt);
      if (!result.success) {
        setSummarizeError(result.error);
        setSummaryText(null);
        return;
      }
      setSummaryText(result.text.trim() || null);
    } catch (e) {
      setSummarizeError(e instanceof Error ? e.message : "Summarize failed.");
      setSummaryText(null);
    } finally {
      setSummarizing(false);
    }
  };

  const resolveTargetShapeId = isHub ? null : shapeId;

  return (
    <Drawer
      visible={open}
      width={width}
      footer={null}
      hideHeader
      onClose={onClose}
      onCancel={onClose}
      className="comments-drawer-no-header [&_.cogs-drawer-header]:!hidden"
    >
      <div className="box-border flex h-full min-h-0 flex-col gap-4 p-4">
        {/* Header with title and close button */}
        <div className="flex shrink-0 items-center justify-between gap-2">
          <div className="text-[15px] font-semibold text-gray-900">{threadTitle}</div>
          <Tooltip content="Close">
            <Button
              type="ghost"
              size="small"
              icon="Close"
              aria-label="Close"
              onClick={onClose}
              className="-mr-2"
            />
          </Tooltip>
        </div>

        {/* Description and subtitle */}
        <div className="-mt-3 shrink-0">
          {!isHub && onNavigateToHub ? (
            <div className="mb-2">
              <Button type="ghost" size="small" onClick={onNavigateToHub}>
                ← All comments
              </Button>
            </div>
          ) : null}
          {isHub ? <div className="text-xs text-gray-500">{hubSubtitle}</div> : null}
          {!isHub && resourceDescLoading && (
            <div className="h-2.5 max-w-[220px] rounded bg-gray-200" aria-hidden />
          )}
          {!isHub && !resourceDescLoading && resourceDescription ? (
            <p className="m-0 line-clamp-2 text-xs italic leading-[1.45] text-gray-500">
              {resourceDescription}
            </p>
          ) : null}
          {!isHub && agentAvailable && summarizeError ? (
            <p className="mt-2 mb-0 text-xs text-red-700">{summarizeError}</p>
          ) : null}
          {!isHub && agentAvailable ? (
            <div className="mt-2">
              <Button
                type="ghost"
                size="small"
                loading={summarizing}
                busyLabel="Summarizing…"
                disabled={summarizeDisabled}
                onClick={() => void handleSummarize()}
              >
                Summarize
              </Button>
            </div>
          ) : null}
        </div>

        {!isHub && agentAvailable && summaryText ? (
          <div className="shrink-0 rounded-lg border border-blue-200 bg-blue-50 p-3 leading-[1.6] text-blue-900">
            <div className="mb-2 text-[13px] font-semibold text-blue-800">Summary</div>
            <div className="text-[13px]">
              <MessageResponse className="prose-sm max-w-none [&_p]:m-0 [&_p]:mb-2 [&_ul]:m-0 [&_ul]:mb-2 [&_ol]:m-0 [&_ol]:mb-2">
                {summaryText}
              </MessageResponse>
            </div>
            <div className="mt-2">
              <Button type="ghost" size="small" onClick={() => setSummaryText(null)}>
                Dismiss
              </Button>
            </div>
          </div>
        ) : null}

        {isHub ? (
          <>
            <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto">
              <div className="text-xs font-semibold text-gray-700">Blueprint-wide</div>
              {blueprintThreadLoading && (
                <p className="m-0 text-[13px] text-gray-500">Loading comments…</p>
              )}
              {!blueprintThreadLoading && roots.length === 0 && (
                <p className="m-0 text-[13px] text-gray-500">No blueprint-wide comments yet.</p>
              )}
              <CommentThread
                roots={roots}
                repliesByParent={repliesByParent}
                profileMap={profileMap}
                onReply={setReplyParentId}
                onResolve={(commentExternalId) =>
                  resolveMu.mutate({ commentExternalId, shapeId: resolveTargetShapeId })
                }
                renderBody={(text, className) => (
                  <CommentBody text={text} profileMap={profileMap} className={className} />
                )}
              />

              <div className="mt-1 border-t border-gray-200 pt-2 text-xs font-semibold text-gray-700">
                On tags
              </div>
              {shapeThreads.length === 0 && (
                <p className="m-0 text-[13px] text-gray-500">
                  No open tag threads. Select a tag on the blueprint to comment on it.
                </p>
              )}
              {shapeThreads.map(({ shapeId: sid, count, latest }) => {
                const resourceLabelThread = getThreadResourceLabel?.(sid)?.trim() ?? "";
                return (
                  <button
                    key={sid}
                    type="button"
                    onClick={() => onSelectShapeThread?.(sid)}
                    className="block w-full cursor-pointer rounded-lg border border-gray-200 bg-white px-3 py-2.5 text-left transition-colors duration-120 hover:bg-gray-50"
                  >
                    {resourceLabelThread ? (
                      <div
                        className="mb-1.5 truncate text-xs font-semibold text-gray-900"
                        title={resourceLabelThread}
                      >
                        {resourceLabelThread}
                      </div>
                    ) : null}
                    <div className="mb-1.5 flex justify-between gap-2">
                      <span className="truncate text-[11px] text-gray-500">
                        {count} comment{count !== 1 ? "s" : ""}
                      </span>
                      <span className="shrink-0 text-[11px] text-gray-400">
                        {new Date(latest.createdAt).toLocaleString()}
                      </span>
                    </div>
                    <AuthorLine
                      authorEmail={latest.authorEmail}
                      profileMap={profileMap}
                      className="mb-[3px]"
                    />
                    <div className="line-clamp-2 text-[13px] leading-[1.4] text-gray-800">
                      {latest.text}
                    </div>
                    <div className="mt-2 text-[11px] font-medium text-emerald-600">
                      View thread →
                    </div>
                  </button>
                );
              })}
            </div>

            <CommentComposer
              canComment={canComment}
              heading="Blueprint-wide comment"
              replyParentId={replyParentId}
              onCancelReply={() => setReplyParentId(null)}
              hasMentionOptions={mentionOptions.length > 0}
              textareaId="shape-comment-general"
              label="Write a general comment"
              textarea={
                <MentionTextarea
                  id="shape-comment-general"
                  value={draft}
                  onChange={setDraft}
                  mentionOptions={mentionOptions}
                  placeholder="Write a general comment… (@ to mention)"
                  sdk={sdk}
                />
              }
              isPending={saveMu.isPending}
              submitDisabled={!draft.trim() || !canComment}
              onSubmit={() => void handleSubmit()}
            />
          </>
        ) : (
          <>
            <div className="flex min-h-0 flex-1 flex-col gap-3 overflow-y-auto">
              {isLoading && <p className="m-0 text-[13px] text-gray-500">Loading comments…</p>}
              {!isLoading && roots.length === 0 && (
                <p className="m-0 text-[13px] text-gray-500">
                  No comments yet. Be the first to comment.
                </p>
              )}
              <CommentThread
                roots={roots}
                repliesByParent={repliesByParent}
                profileMap={profileMap}
                onReply={setReplyParentId}
                onResolve={(commentExternalId) =>
                  resolveMu.mutate({ commentExternalId, shapeId: resolveTargetShapeId })
                }
                renderBody={(text, className) => (
                  <CommentBody text={text} profileMap={profileMap} className={className} />
                )}
              />
            </div>

            <CommentComposer
              canComment={canComment}
              replyParentId={replyParentId}
              onCancelReply={() => setReplyParentId(null)}
              hasMentionOptions={mentionOptions.length > 0}
              textareaId="shape-comment-reply"
              label="Write a comment"
              textarea={
                <MentionTextarea
                  id="shape-comment-reply"
                  value={draft}
                  onChange={setDraft}
                  mentionOptions={mentionOptions}
                  placeholder="Write a comment… (@ to mention)"
                  sdk={sdk}
                />
              }
              isPending={saveMu.isPending}
              submitDisabled={!draft.trim() || !canComment}
              onSubmit={() => void handleSubmit()}
            />
          </>
        )}
      </div>
      <div
        onMouseDown={(e) => {
          if (e.button !== 0) return;
          e.preventDefault();
          const startX = e.clientX;
          const startWidth = width;
          const handleMove = (moveEvent: MouseEvent) => {
            const delta = moveEvent.clientX - startX;
            const newWidth = Math.max(300, Math.min(900, startWidth - delta));
            onWidthChange?.(newWidth);
          };
          const handleUp = () => {
            document.removeEventListener("mousemove", handleMove);
            document.removeEventListener("mouseup", handleUp);
          };
          document.addEventListener("mousemove", handleMove);
          document.addEventListener("mouseup", handleUp);
        }}
        className="absolute top-0 bottom-0 left-0 z-[1000] w-1 cursor-col-resize bg-gray-200 transition-colors duration-150 hover:bg-gray-400"
      />
    </Drawer>
  );
}

export function accessRightsToMentionOptions(
  accessRights: AccessRight[] | undefined
): MentionOption[] {
  const seen = new Set<string>();
  const out: MentionOption[] = [];
  for (const a of accessRights ?? []) {
    if (!a.email || seen.has(a.email.toLowerCase())) continue;
    seen.add(a.email.toLowerCase());
    out.push({
      email: a.email.toLowerCase(),
      displayName: a.name?.trim() || a.email,
    });
  }
  return out.sort((a, b) => a.displayName.localeCompare(b.displayName));
}
