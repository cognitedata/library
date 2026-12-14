import type { UnsavedShape } from "@/Blueprint/utils/save-robustness";
import { Button, Dropdown, Icon, Tooltip } from "@cognite/cogs.js";
import { IconAlertTriangle, IconWifiOff } from "@tabler/icons-react";

export type SaveStatusView = {
  /** A save is running, about to run, waiting for something, or retrying. */
  saving: boolean;
  /** True only while a real write to CDF is in flight. */
  writing?: boolean;
  /** What the save is waiting for, or why it failed. */
  reason?: string;
  /** Saving stopped working; offer a retry. */
  failed: boolean;
  /** False when a retry cannot help (the blueprint was deleted); no Retry button then. */
  retryable?: boolean;
  /** The browser has no connection; saving resumes on its own when it is back. */
  offline?: boolean;
  onRetry: () => void;
  /** Shapes left out of the last save. */
  unsavedShapes: UnsavedShape[];
  onShowShape: (shapeId: string) => void;
  onDeleteShape: (shapeId: string) => void;
};

const textClass = "whitespace-nowrap text-xs text-muted-foreground";

function UnsavedShapesMenu({
  shapes,
  onShowShape,
  onDeleteShape,
}: {
  shapes: UnsavedShape[];
  onShowShape: (id: string) => void;
  onDeleteShape: (id: string) => void;
}) {
  const label = shapes.length === 1 ? "1 shape not saved" : `${shapes.length} shapes not saved`;
  return (
    <Dropdown
      placement="bottom-end"
      content={
        <div className="flex w-80 flex-col gap-1 rounded-md border border-border bg-background p-2 shadow-lg">
          {shapes.map((s) => (
            <div key={s.id} className="flex items-center gap-2 rounded px-2 py-1.5">
              <div className="min-w-0 flex-1">
                <div className="truncate text-sm font-medium">
                  {s.name ? `${s.type} · ${s.name}` : s.type}
                </div>
                <div className="truncate text-xs text-muted-foreground">{s.reason}</div>
              </div>
              <Button type="ghost" size="small" onClick={() => onShowShape(s.id)}>
                Show
              </Button>
              <Button type="ghost-destructive" size="small" onClick={() => onDeleteShape(s.id)}>
                Delete shape
              </Button>
            </div>
          ))}
        </div>
      }
    >
      <button
        type="button"
        className="inline-flex items-center gap-1 whitespace-nowrap rounded border-none bg-transparent px-1 py-0.5 text-xs font-medium text-amber-700 hover:bg-amber-50"
        aria-label={label}
      >
        <IconAlertTriangle size={14} stroke={1.75} aria-hidden />
        {label}
      </button>
    </Dropdown>
  );
}

/**
 * The status' fixed box: as wide as its longest fixed message ("Not saved" + Retry), right-aligned
 * next to the top-bar buttons, so they never shift as the status changes. Longer text (a waiting
 * reason) truncates; its full text is in the tooltip.
 */
export const SAVE_STATUS_SLOT_CLASS =
  "inline-flex w-44 min-w-0 flex-none items-center justify-end overflow-hidden";

/** The save status in the top bar: "Saving…", "Not saved", unsaved shapes, or nothing. */
export function SaveStatusIndicator(props: {
  status: SaveStatusView;
  /** "Saved just now" etc., shown when nothing else needs saying. */
  savedText?: string;
}) {
  return (
    <span className={SAVE_STATUS_SLOT_CLASS} data-testid="save-status-slot">
      <SaveStatusContent {...props} />
    </span>
  );
}

function SaveStatusContent({
  status,
  savedText,
}: {
  status: SaveStatusView;
  savedText?: string;
}) {
  if (status.offline && (status.saving || status.failed)) {
    return (
      <Tooltip content={status.reason ?? "Changes save when you're back online"} position="bottom">
        <span className="inline-flex items-center gap-1 whitespace-nowrap text-xs font-medium text-amber-700">
          <IconWifiOff size={14} stroke={1.75} aria-hidden />
          Offline, not saved
        </span>
      </Tooltip>
    );
  }
  if (status.failed) {
    return (
      <span className="inline-flex items-center gap-2">
        <Tooltip content={status.reason ?? "Save failed"} position="bottom">
          <span className="inline-flex items-center gap-1 whitespace-nowrap text-xs font-medium text-red-700">
            <IconAlertTriangle size={14} stroke={1.75} aria-hidden />
            Not saved
          </span>
        </Tooltip>
        {status.retryable !== false && (
          <Button type="ghost" size="small" onClick={status.onRetry}>
            Retry
          </Button>
        )}
      </span>
    );
  }
  if (status.saving) {
    const isRealWrite = status.writing === true;
    const blockedReason = !isRealWrite && status.reason ? status.reason : undefined;
    const text = !blockedReason
      ? "Saving…"
      : blockedReason.endsWith("…")
        ? blockedReason
        : `${blockedReason}…`;

    const content = (
      <span
        className={`inline-flex min-w-0 max-w-full items-center gap-1 truncate ${textClass}`}
        aria-live="polite"
      >
        <Icon type="Loader" size={12} className="shrink-0" />
        <span className="truncate">{text}</span>
      </span>
    );
    return status.reason ? (
      <Tooltip content={status.reason} position="bottom">
        {content}
      </Tooltip>
    ) : (
      content
    );
  }
  if (status.unsavedShapes.length > 0) {
    return (
      <UnsavedShapesMenu
        shapes={status.unsavedShapes}
        onShowShape={status.onShowShape}
        onDeleteShape={status.onDeleteShape}
      />
    );
  }
  return savedText ? <span className={`truncate ${textClass}`}>{savedText}</span> : null;
}
