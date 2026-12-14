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
import { resolveProfileDisplayName } from "@/contexts/ProfilesContext";
import type { CogniteOrnate } from "@/ornate";
import { BLUEPRINT_LEVEL_COMMENT_MAP_KEY, markShapeSeen } from "@/utils/commentReadState";
import { Button, Drawer, Tooltip } from "@cognite/cogs.js";
import type { CogniteClient } from "@cognite/sdk";
import {
  type CSSProperties,
  type KeyboardEvent,
  type ReactNode,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import styled from "styled-components";

const DrawerStyled = styled(Drawer)`
  .cogs-drawer-header {
    display: none !important;
  }
`;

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
          style={{
            display: "inline-block",
            background: "#d1fae5",
            color: "#065f46",
            borderRadius: 4,
            padding: "1px 5px",
            fontSize: 12,
            fontWeight: 500,
            lineHeight: "1.5",
          }}
        >
          {label}
        </span>
      );
    }
    if (/^@@?[\w.+-]+$/.test(part)) {
      return (
        <span
          key={`mention-partial|${parts.slice(0, i + 1).join("|")}`}
          style={{
            display: "inline-block",
            background: "#ecfdf5",
            color: "#059669",
            borderRadius: 4,
            padding: "1px 5px",
            fontSize: 12,
            fontWeight: 500,
            lineHeight: "1.5",
          }}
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
    <div style={{ position: "relative" }}>
      <textarea
        ref={ref}
        id={id}
        style={{
          width: "100%",
          minHeight: 88,
          resize: "vertical",
          borderRadius: 6,
          border: "1px solid #d1d5db",
          padding: "8px 10px",
          fontSize: 13,
          color: "#111827",
          outline: "none",
          boxSizing: "border-box",
          fontFamily: "inherit",
          lineHeight: "1.5",
        }}
        placeholder={placeholder}
        value={value}
        onChange={(e) => handleChange(e.target.value)}
        onKeyDown={handleKeyDown}
        onFocus={(e) => {
          e.currentTarget.style.borderColor = "#059669";
        }}
        onBlur={(e) => {
          e.currentTarget.style.borderColor = "#d1d5db";
          // Delay so click on suggestion registers before blur hides it
          setTimeout(closeSuggestions, 150);
        }}
      />
      {suggestions.length > 0 && (
        <div
          style={{
            position: "absolute",
            bottom: "calc(100% + 4px)",
            left: 0,
            right: 0,
            background: "#fff",
            border: "1px solid #d1d5db",
            borderRadius: 6,
            boxShadow: "0 4px 12px rgba(0,0,0,0.10)",
            zIndex: 100,
            overflow: "hidden",
          }}
        >
          {suggestions.map((opt, idx) => (
            <button
              key={`${opt.email}|${idx}`}
              type="button"
              onMouseDown={(e) => {
                e.preventDefault(); // prevent textarea blur before click fires
                insertSuggestion(opt);
              }}
              style={{
                display: "block",
                width: "100%",
                textAlign: "left",
                padding: "7px 12px",
                fontSize: 12,
                color: "#111827",
                background: idx === selectedIdx ? "#ecfdf5" : "transparent",
                border: "none",
                cursor: "pointer",
                borderBottom: idx < suggestions.length - 1 ? "1px solid #f3f4f6" : "none",
              }}
              onMouseEnter={() => setSelectedIdx(idx)}
            >
              <span style={{ color: "#059669", fontWeight: 500, marginRight: 2 }}>@</span>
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
  style,
}: {
  text: string;
  profileMap?: Map<string, string>;
  style?: CSSProperties;
}) {
  return (
    <p
      style={{
        margin: "8px 0 8px",
        fontSize: 13,
        color: "#1f2937",
        lineHeight: "1.5",
        whiteSpace: "pre-wrap",
        ...style,
      }}
    >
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
    <DrawerStyled
      visible={open}
      width={width}
      footer={null}
      hideHeader
      onClose={onClose}
      onCancel={onClose}
      className="comments-drawer-no-header"
    >
      <div
        style={{
          display: "flex",
          flexDirection: "column",
          height: "100%",
          padding: "16px 16px 16px",
          gap: 16,
          boxSizing: "border-box",
          minHeight: 0,
        }}
      >
        {/* Header with title and close button */}
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 8,
            flexShrink: 0,
          }}
        >
          <div style={{ fontSize: 15, fontWeight: 600, color: "#111827" }}>{threadTitle}</div>
          <Tooltip content="Close">
            <Button
              type="ghost"
              size="small"
              icon="Close"
              aria-label="Close"
              onClick={onClose}
              style={{ marginRight: "-8px" }}
            />
          </Tooltip>
        </div>

        {/* Description and subtitle */}
        <div style={{ flexShrink: 0, marginTop: "-12px" }}>
          {!isHub && onNavigateToHub ? (
            <div style={{ marginBottom: 8 }}>
              <Button type="ghost" size="small" onClick={onNavigateToHub}>
                ← All comments
              </Button>
            </div>
          ) : null}
          {isHub ? <div style={{ fontSize: 12, color: "#6b7280" }}>{hubSubtitle}</div> : null}
          {!isHub && resourceDescLoading && (
            <div
              style={{
                height: 10,
                maxWidth: 220,
                borderRadius: 4,
                background: "#e5e7eb",
              }}
              aria-hidden
            />
          )}
          {!isHub && !resourceDescLoading && resourceDescription ? (
            <p
              style={{
                margin: "0",
                fontSize: 12,
                color: "#6b7280",
                fontStyle: "italic",
                lineHeight: 1.45,
                display: "-webkit-box",
                WebkitLineClamp: 2,
                WebkitBoxOrient: "vertical",
                overflow: "hidden",
              }}
            >
              {resourceDescription}
            </p>
          ) : null}
          {!isHub && agentAvailable && summarizeError ? (
            <p style={{ margin: "8px 0 0", fontSize: 12, color: "#b91c1c" }}>{summarizeError}</p>
          ) : null}
          {!isHub && agentAvailable ? (
            <div style={{ marginTop: "8px" }}>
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
          <div
            style={{
              flexShrink: 0,
              borderRadius: 8,
              border: "1px solid #bfdbfe",
              background: "#eff6ff",
              padding: "12px 12px",
              color: "#1e3a8a",
              lineHeight: 1.6,
            }}
          >
            <div style={{ fontWeight: 600, marginBottom: 8, color: "#1e40af", fontSize: 13 }}>
              Summary
            </div>
            <div style={{ fontSize: 13 }}>
              <MessageResponse className="prose-sm max-w-none [&_p]:m-0 [&_p]:mb-2 [&_ul]:m-0 [&_ul]:mb-2 [&_ol]:m-0 [&_ol]:mb-2">
                {summaryText}
              </MessageResponse>
            </div>
            <div style={{ marginTop: 8 }}>
              <Button type="ghost" size="small" onClick={() => setSummaryText(null)}>
                Dismiss
              </Button>
            </div>
          </div>
        ) : null}

        {isHub ? (
          <>
            <div
              style={{
                flex: 1,
                overflowY: "auto",
                display: "flex",
                flexDirection: "column",
                gap: 12,
                minHeight: 0,
              }}
            >
              <div style={{ fontSize: 12, fontWeight: 600, color: "#374151" }}>Blueprint-wide</div>
              {blueprintThreadLoading && (
                <p style={{ fontSize: 13, color: "#6b7280", margin: 0 }}>Loading comments…</p>
              )}
              {!blueprintThreadLoading && roots.length === 0 && (
                <p style={{ fontSize: 13, color: "#6b7280", margin: 0 }}>
                  No blueprint-wide comments yet.
                </p>
              )}
              {roots.map((root) => (
                <div
                  key={root.externalId}
                  style={{
                    borderRadius: 8,
                    border: "1px solid #e5e7eb",
                    padding: "10px 12px",
                    background: root.resolved ? "#f9fafb" : "#fff",
                    opacity: root.resolved ? 0.75 : 1,
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                    <span
                      style={{
                        fontSize: 12,
                        fontWeight: 500,
                        color: "#374151",
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={root.authorEmail}
                    >
                      {resolveProfileDisplayName(root.authorEmail, profileMap)}
                    </span>
                    <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
                      {new Date(root.createdAt).toLocaleString()}
                    </span>
                  </div>
                  <CommentBody text={root.text} profileMap={profileMap} />
                  <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
                    <Button
                      type="ghost"
                      size="small"
                      onClick={() => setReplyParentId(root.externalId)}
                    >
                      Reply
                    </Button>
                    {!root.resolved && (
                      <Button
                        type="ghost"
                        size="small"
                        onClick={() =>
                          resolveMu.mutate({
                            commentExternalId: root.externalId,
                            shapeId: resolveTargetShapeId,
                          })
                        }
                      >
                        Resolve
                      </Button>
                    )}
                  </div>
                  {(repliesByParent.get(root.externalId) ?? []).slice(0, 50).map((r) => (
                    <div
                      key={r.externalId}
                      style={{
                        marginTop: 10,
                        marginLeft: 12,
                        borderLeft: "2px solid #e5e7eb",
                        paddingLeft: 12,
                      }}
                    >
                      <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                        <span
                          style={{
                            fontSize: 12,
                            fontWeight: 500,
                            color: "#4b5563",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                          title={r.authorEmail}
                        >
                          {resolveProfileDisplayName(r.authorEmail, profileMap)}
                        </span>
                        <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
                          {new Date(r.createdAt).toLocaleString()}
                        </span>
                      </div>
                      <CommentBody
                        text={r.text}
                        profileMap={profileMap}
                        style={{ margin: "6px 0 6px" }}
                      />
                      <Button
                        type="ghost"
                        size="small"
                        onClick={() => setReplyParentId(root.externalId)}
                      >
                        Reply
                      </Button>
                    </div>
                  ))}
                </div>
              ))}

              <div
                style={{
                  fontSize: 12,
                  fontWeight: 600,
                  color: "#374151",
                  marginTop: 4,
                  paddingTop: 8,
                  borderTop: "1px solid #e5e7eb",
                }}
              >
                On tags
              </div>
              {shapeThreads.length === 0 && (
                <p style={{ fontSize: 13, color: "#6b7280", margin: 0 }}>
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
                    style={{
                      display: "block",
                      width: "100%",
                      textAlign: "left",
                      border: "1px solid #e5e7eb",
                      borderRadius: 8,
                      padding: "10px 12px",
                      background: "#fff",
                      cursor: "pointer",
                      transition: "background 120ms",
                    }}
                    onMouseEnter={(e) => {
                      (e.currentTarget as HTMLButtonElement).style.background = "#f9fafb";
                    }}
                    onMouseLeave={(e) => {
                      (e.currentTarget as HTMLButtonElement).style.background = "#fff";
                    }}
                  >
                    {resourceLabelThread ? (
                      <div
                        style={{
                          fontSize: 12,
                          fontWeight: 600,
                          color: "#111827",
                          marginBottom: 6,
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                          whiteSpace: "nowrap",
                        }}
                        title={resourceLabelThread}
                      >
                        {resourceLabelThread}
                      </div>
                    ) : null}
                    <div
                      style={{
                        display: "flex",
                        justifyContent: "space-between",
                        gap: 8,
                        marginBottom: 6,
                      }}
                    >
                      <span
                        style={{
                          fontSize: 11,
                          color: "#6b7280",
                          overflow: "hidden",
                          textOverflow: "ellipsis",
                          whiteSpace: "nowrap",
                        }}
                      >
                        {count} comment{count !== 1 ? "s" : ""}
                      </span>
                      <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
                        {new Date(latest.createdAt).toLocaleString()}
                      </span>
                    </div>
                    <div
                      style={{ fontSize: 12, fontWeight: 500, color: "#374151", marginBottom: 3 }}
                      title={latest.authorEmail}
                    >
                      {resolveProfileDisplayName(latest.authorEmail, profileMap)}
                    </div>
                    <div
                      style={{
                        fontSize: 13,
                        color: "#1f2937",
                        overflow: "hidden",
                        display: "-webkit-box",
                        WebkitLineClamp: 2,
                        WebkitBoxOrient: "vertical",
                        lineHeight: "1.4",
                      }}
                    >
                      {latest.text}
                    </div>
                    <div style={{ marginTop: 8, fontSize: 11, color: "#059669", fontWeight: 500 }}>
                      View thread →
                    </div>
                  </button>
                );
              })}
            </div>

            <div
              style={{
                flexShrink: 0,
                borderTop: "1px solid #e5e7eb",
                paddingTop: 12,
                display: "flex",
                flexDirection: "column",
                gap: 8,
              }}
            >
              {!canComment ? (
                <p style={{ margin: 0, fontSize: 13, color: "#6b7280" }}>
                  You don&apos;t have access to comment on this blueprint.
                </p>
              ) : (
                <>
                  <div style={{ fontSize: 12, fontWeight: 600, color: "#374151" }}>
                    Blueprint-wide comment
                  </div>
                  {replyParentId && (
                    <div style={{ fontSize: 12, color: "#374151" }}>
                      Replying to thread —{" "}
                      <button
                        type="button"
                        style={{
                          color: "#059669",
                          textDecoration: "underline",
                          background: "none",
                          border: "none",
                          cursor: "pointer",
                          padding: 0,
                          fontSize: 12,
                        }}
                        onClick={() => setReplyParentId(null)}
                      >
                        cancel
                      </button>
                    </div>
                  )}
                  {mentionOptions.length > 0 && (
                    <div style={{ fontSize: 11, color: "#9ca3af" }}>
                      Type <span style={{ color: "#059669", fontWeight: 600 }}>@</span> to mention a
                      collaborator
                    </div>
                  )}
                  <label htmlFor="shape-comment-general" className="sr-only">
                    Write a general comment
                  </label>
                  <MentionTextarea
                    id="shape-comment-general"
                    value={draft}
                    onChange={setDraft}
                    mentionOptions={mentionOptions}
                    placeholder="Write a general comment… (@ to mention)"
                    sdk={sdk}
                  />
                  <Button
                    type="primary"
                    loading={saveMu.isPending}
                    busyLabel="Posting…"
                    disabled={!draft.trim() || !canComment}
                    onClick={() => void handleSubmit()}
                  >
                    Post
                  </Button>
                </>
              )}
            </div>
          </>
        ) : (
          <>
            <div
              style={{
                flex: 1,
                overflowY: "auto",
                display: "flex",
                flexDirection: "column",
                gap: 12,
                minHeight: 0,
              }}
            >
              {isLoading && (
                <p style={{ fontSize: 13, color: "#6b7280", margin: 0 }}>Loading comments…</p>
              )}
              {!isLoading && roots.length === 0 && (
                <p style={{ fontSize: 13, color: "#6b7280", margin: 0 }}>
                  No comments yet. Be the first to comment.
                </p>
              )}
              {roots.map((root) => (
                <div
                  key={root.externalId}
                  style={{
                    borderRadius: 8,
                    border: "1px solid #e5e7eb",
                    padding: "10px 12px",
                    background: root.resolved ? "#f9fafb" : "#fff",
                    opacity: root.resolved ? 0.75 : 1,
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                    <span
                      style={{
                        fontSize: 12,
                        fontWeight: 500,
                        color: "#374151",
                        overflow: "hidden",
                        textOverflow: "ellipsis",
                        whiteSpace: "nowrap",
                      }}
                      title={root.authorEmail}
                    >
                      {resolveProfileDisplayName(root.authorEmail, profileMap)}
                    </span>
                    <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
                      {new Date(root.createdAt).toLocaleString()}
                    </span>
                  </div>
                  <CommentBody text={root.text} profileMap={profileMap} />
                  <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
                    <Button
                      type="ghost"
                      size="small"
                      onClick={() => setReplyParentId(root.externalId)}
                    >
                      Reply
                    </Button>
                    {!root.resolved && (
                      <Button
                        type="ghost"
                        size="small"
                        onClick={() =>
                          resolveMu.mutate({
                            commentExternalId: root.externalId,
                            shapeId: resolveTargetShapeId,
                          })
                        }
                      >
                        Resolve
                      </Button>
                    )}
                  </div>
                  {(repliesByParent.get(root.externalId) ?? []).slice(0, 50).map((r) => (
                    <div
                      key={r.externalId}
                      style={{
                        marginTop: 10,
                        marginLeft: 12,
                        borderLeft: "2px solid #e5e7eb",
                        paddingLeft: 12,
                      }}
                    >
                      <div style={{ display: "flex", justifyContent: "space-between", gap: 8 }}>
                        <span
                          style={{
                            fontSize: 12,
                            fontWeight: 500,
                            color: "#4b5563",
                            overflow: "hidden",
                            textOverflow: "ellipsis",
                            whiteSpace: "nowrap",
                          }}
                          title={r.authorEmail}
                        >
                          {resolveProfileDisplayName(r.authorEmail, profileMap)}
                        </span>
                        <span style={{ fontSize: 11, color: "#9ca3af", flexShrink: 0 }}>
                          {new Date(r.createdAt).toLocaleString()}
                        </span>
                      </div>
                      <CommentBody
                        text={r.text}
                        profileMap={profileMap}
                        style={{ margin: "6px 0 6px" }}
                      />
                      <Button
                        type="ghost"
                        size="small"
                        onClick={() => setReplyParentId(root.externalId)}
                      >
                        Reply
                      </Button>
                    </div>
                  ))}
                </div>
              ))}
            </div>

            <div
              style={{
                flexShrink: 0,
                borderTop: "1px solid #e5e7eb",
                paddingTop: 12,
                display: "flex",
                flexDirection: "column",
                gap: 8,
              }}
            >
              {!canComment ? (
                <p style={{ margin: 0, fontSize: 13, color: "#6b7280" }}>
                  You don&apos;t have access to comment on this blueprint.
                </p>
              ) : (
                <>
                  {replyParentId && (
                    <div style={{ fontSize: 12, color: "#374151" }}>
                      Replying to thread —{" "}
                      <button
                        type="button"
                        style={{
                          color: "#059669",
                          textDecoration: "underline",
                          background: "none",
                          border: "none",
                          cursor: "pointer",
                          padding: 0,
                          fontSize: 12,
                        }}
                        onClick={() => setReplyParentId(null)}
                      >
                        cancel
                      </button>
                    </div>
                  )}
                  {mentionOptions.length > 0 && (
                    <div style={{ fontSize: 11, color: "#9ca3af" }}>
                      Type <span style={{ color: "#059669", fontWeight: 600 }}>@</span> to mention a
                      collaborator
                    </div>
                  )}
                  <label htmlFor="shape-comment-reply" className="sr-only">
                    Write a comment
                  </label>
                  <MentionTextarea
                    id="shape-comment-reply"
                    value={draft}
                    onChange={setDraft}
                    mentionOptions={mentionOptions}
                    placeholder="Write a comment… (@ to mention)"
                    sdk={sdk}
                  />
                  <Button
                    type="primary"
                    loading={saveMu.isPending}
                    busyLabel="Posting…"
                    disabled={!draft.trim() || !canComment}
                    onClick={() => void handleSubmit()}
                  >
                    Post
                  </Button>
                </>
              )}
            </div>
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
        style={{
          position: "absolute",
          left: 0,
          top: 0,
          bottom: 0,
          width: "4px",
          cursor: "col-resize",
          backgroundColor: "#e5e7eb",
          transition: "backgroundColor 150ms",
          zIndex: 1000,
        }}
        onMouseEnter={(e) => {
          e.currentTarget.style.backgroundColor = "#9ca3af";
        }}
        onMouseLeave={(e) => {
          e.currentTarget.style.backgroundColor = "#e5e7eb";
        }}
      />
    </DrawerStyled>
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

export function accessRightsToMentionEmails(accessRights: AccessRight[] | undefined): string[] {
  return accessRightsToMentionOptions(accessRights).map((o) => o.email);
}
