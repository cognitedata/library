import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useNavigation } from "@/contexts/NavigationContext";
import { Tooltip } from "@cognite/cogs.js";
import { IconArrowLeft, IconPencil } from "@tabler/icons-react";
import type { CSSProperties, MutableRefObject, ReactNode } from "react";
import { useEffect, useMemo, useRef, useState } from "react";

import { SaveStatusIndicator, type SaveStatusView } from "./SaveStatusIndicator";

type TopBarComponentProps = {
  title?: string;
  style?: CSSProperties;
  onTitleChange?: (nextTitle: string) => void;
  isEditable?: boolean;
  /** Why the blueprint is view only; shows the "View only" chip. */
  viewOnlyReason?: string;
  lastSavedAt?: Date | null;
  isSaving?: boolean;
  isExplicitSavePending?: boolean;
  /** Autosave state; when given it replaces the plain "Saving…" / "Saved …" text. */
  saveStatus?: SaveStatusView;
  actions?: ReactNode;
  /** Rendered right after the save status, so the button sits next to what it saves. */
  saveButton?: ReactNode;
  /** Rendered after the save status, right before the account avatar. */
  trailingActions?: ReactNode;
  /** Filled with a function that starts the same title edit as the pencil next to the title. */
  startRenameRef?: MutableRefObject<(() => void) | null>;
};

function initialsFromEmail(email: string): string {
  const local = email.split("@")[0]?.trim() || "";
  if (!local) return "?";
  const parts = local.split(/[.\-_]/).filter(Boolean);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase().slice(0, 2);
  }
  return local.slice(0, 2).toUpperCase();
}

function formatLastSaved(date: Date): string {
  const seconds = Math.floor((Date.now() - date.getTime()) / 1000);
  if (seconds < 10) return "Saved just now";
  if (seconds < 90) return `Saved ${seconds}s ago`;
  const mins = Math.floor(seconds / 60);
  return `Saved ${mins}m ago`;
}

const TopBarComponent = ({
  title,
  style,
  onTitleChange,
  isEditable,
  viewOnlyReason,
  lastSavedAt,
  isSaving,
  isExplicitSavePending,
  saveStatus,
  actions,
  saveButton,
  trailingActions,
  startRenameRef,
}: TopBarComponentProps) => {
  const showSaving = Boolean(isExplicitSavePending || isSaving);
  const titleLocked = showSaving;
  const { user } = useServiceContext();
  const { navigate } = useNavigation();
  const titleElRef = useRef<HTMLSpanElement | null>(null);
  const isTitleFocusedRef = useRef(false);

  const displayTitle = title || "Untitled Blueprint";

  const setTitleElRef = (el: HTMLSpanElement | null) => {
    titleElRef.current = el;
    if (el && !isTitleFocusedRef.current && el.textContent !== displayTitle) {
      el.textContent = displayTitle;
    }
  };

  const startTitleEdit = () => {
    const el = titleElRef.current;
    if (!el || el.getAttribute("contenteditable") !== "true") return;
    el.focus();
    const selection = window.getSelection();
    const range = document.createRange();
    range.selectNodeContents(el);
    selection?.removeAllRanges();
    selection?.addRange(range);
  };
  const startTitleEditRef = useRef(startTitleEdit);
  startTitleEditRef.current = startTitleEdit;
  useEffect(() => {
    if (!startRenameRef) return;
    startRenameRef.current = () => startTitleEditRef.current();
    return () => {
      startRenameRef.current = null;
    };
  }, [startRenameRef]);

  // Sync server title into the contentEditable node only when the user is not editing.
  // Using {title} as React children resets the DOM on every parent re-render (e.g. save
  // completing while the save-guard dialog is open).
  useEffect(() => {
    const el = titleElRef.current;
    if (!el || isTitleFocusedRef.current) return;
    if (el.textContent !== displayTitle) {
      el.textContent = displayTitle;
    }
  }, [displayTitle]);

  // Tick to refresh the relative "X ago" display every 30s without re-rendering BlueprintPage.
  const [, setTick] = useState(0);
  useEffect(() => {
    if (!lastSavedAt) return;
    const timer = setInterval(() => setTick((n) => n + 1), 30_000);
    return () => clearInterval(timer);
  }, [lastSavedAt]);

  const email = user?.email || "User";
  const avatarInitials = useMemo(() => initialsFromEmail(email), [email]);

  return (
    <header
      style={{
        display: "flex",
        alignItems: "center",
        height: 48,
        padding: "0 16px",
        gap: 12,
        background: "white",
        borderBottom: "1px solid #e5e7eb",
        width: "100%",
        flexShrink: 0,
        boxSizing: "border-box",
        ...style,
      }}
    >
      {/* Left: back arrow + title */}
      <div style={{ display: "flex", alignItems: "center", gap: 10, flex: 1, minWidth: 0 }}>
        <Tooltip content="Back" position="bottom">
          <button
            type="button"
            onClick={() => navigate("home")}
            style={{
              display: "flex",
              alignItems: "center",
              justifyContent: "center",
              width: 32,
              height: 32,
              flexShrink: 0,
              borderRadius: 6,
              border: "none",
              background: "transparent",
              cursor: "pointer",
              color: "#6b7280",
            }}
            onMouseEnter={(e) => {
              (e.currentTarget as HTMLButtonElement).style.background = "#f3f4f6";
            }}
            onMouseLeave={(e) => {
              (e.currentTarget as HTMLButtonElement).style.background = "transparent";
            }}
            aria-label="Back to home"
          >
            <IconArrowLeft size={16} stroke={1.75} />
          </button>
        </Tooltip>

        <div className="border-l border-gray-200 pl-3 min-w-0 flex-1">
          {isEditable ? (
            // The tooltip anchor is `width: fit-content`; the width limit goes on it, not inside it.
            <div className="inline-flex items-center gap-1 max-w-full min-w-0 [&>:first-child]:min-w-0 [&>:first-child]:max-w-[calc(100%-22px)]">
              <DisabledReasonTooltip
                reason={titleLocked && "Saving…"}
                className="inline-flex min-w-0 max-w-full"
                alwaysRenderWrapper
              >
                <span
                  ref={setTitleElRef}
                  contentEditable={!titleLocked}
                  suppressContentEditableWarning
                  aria-busy={titleLocked}
                  onFocus={() => {
                    isTitleFocusedRef.current = true;
                  }}
                  onBlur={(e) => {
                    isTitleFocusedRef.current = false;
                    if (!onTitleChange || titleLocked) return;
                    onTitleChange(e.currentTarget.textContent || "Untitled Blueprint");
                  }}
                  onKeyDown={(e) => {
                    if (!onTitleChange || titleLocked) return;
                    if (e.key === "Enter") {
                      e.preventDefault();
                      (e.currentTarget as HTMLElement).blur();
                    }
                  }}
                  className={`inline-block max-w-full text-[15px] font-semibold leading-5 text-gray-900 outline-none truncate whitespace-nowrap ${
                    titleLocked ? "cursor-default opacity-60" : "cursor-text opacity-100"
                  }`}
                />
              </DisabledReasonTooltip>
              {!titleLocked ? (
                <Tooltip content="Edit name" position="bottom">
                  <button
                    type="button"
                    tabIndex={-1}
                    aria-label="Edit blueprint name"
                    onClick={startTitleEdit}
                    className="inline-flex shrink-0 items-center justify-center p-0.5 border-none bg-transparent text-gray-400 cursor-pointer rounded hover:text-gray-500 hover:bg-gray-100"
                  >
                    <IconPencil size={14} stroke={1.75} aria-hidden />
                  </button>
                </Tooltip>
              ) : (
                <span aria-hidden className="w-[18px] shrink-0" />
              )}
            </div>
          ) : (
            <span
              className={`block text-[15px] leading-5 truncate whitespace-nowrap ${
                title ? "font-semibold text-gray-900" : "font-normal text-gray-400"
              }`}
            >
              {title || "Untitled Blueprint"}
            </span>
          )}
        </div>
      </div>

      {/* Right: actions + save status + avatar dropdown */}
      <div className="flex items-center gap-3">
        {viewOnlyReason ? (
          <DisabledReasonTooltip reason={viewOnlyReason}>
            <span
              data-testid="view-only-chip"
              className="inline-flex items-center rounded-full bg-gray-100 px-2 py-0.5 text-xs font-medium text-gray-700"
            >
              View only
            </span>
          </DisabledReasonTooltip>
        ) : null}
        {actions}
        {saveStatus ? (
          <SaveStatusIndicator
            status={{ ...saveStatus, saving: saveStatus.saving || showSaving }}
            savedText={lastSavedAt ? formatLastSaved(lastSavedAt) : undefined}
          />
        ) : (
          <>
            {lastSavedAt && !showSaving && (
              <span className="whitespace-nowrap text-xs text-gray-400">
                {formatLastSaved(lastSavedAt)}
              </span>
            )}
            {showSaving && <span className="whitespace-nowrap text-xs text-gray-400">Saving…</span>}
          </>
        )}
        {saveButton}
        {trailingActions}
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            width: 32,
            height: 32,
            flexShrink: 0,
            borderRadius: "50%",
            background: "#f3f4f6",
            fontSize: 12,
            fontWeight: 600,
            color: "#374151",
            userSelect: "none",
          }}
          aria-label={email}
          title={email}
        >
          {avatarInitials}
        </div>
      </div>
    </header>
  );
};

export default TopBarComponent;
