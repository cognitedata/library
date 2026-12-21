import { LAYER_CLASS } from "@/utils/layers";
import { Button, Icon } from "@cognite/cogs.js";
import {
  IconAlertCircle,
  IconAlertTriangle,
  IconCircleCheck,
  IconInfoCircle,
  IconTrash,
} from "@tabler/icons-react";
import { type ComponentPropsWithoutRef, useEffect, useRef, useState } from "react";

export type ToastVariant = "error" | "success" | "info" | "warning" | "delete";

/** How long a toast stays when the caller doesn't say: errors a little longer. */
export function defaultToastDuration(variant: ToastVariant): number {
  return variant === "error" ? 8000 : 6000;
}

const VARIANT_STYLES: Record<
  ToastVariant,
  {
    wrapper: string;
    icon: string;
    title: string;
    message: string;
    fileName: string;
    bar: string;
  }
> = {
  error: {
    wrapper: "border-[#FCA5A5] bg-[#FEF2F2]",
    icon: "bg-[#DC2626]",
    title: "text-[#991B1B]",
    message: "text-[#7F1D1D]",
    fileName: "text-[#991B1B]",
    bar: "bg-[#DC2626]",
  },
  delete: {
    wrapper: "border-[#FCA5A5] bg-[#FEF2F2]",
    icon: "bg-[#DC2626]",
    title: "text-[#991B1B]",
    message: "text-[#7F1D1D]",
    fileName: "text-[#991B1B]",
    bar: "bg-[#DC2626]",
  },
  success: {
    wrapper: "border-[#86EFAC] bg-[#F0FDF4]",
    icon: "bg-[#16A34A]",
    title: "text-[#166534]",
    message: "text-[#14532D]",
    fileName: "text-[#166534]",
    bar: "bg-[#16A34A]",
  },
  warning: {
    wrapper: "border-[#FDE68A] bg-[#FFFBEB]",
    icon: "bg-[#D97706]",
    title: "text-[#92400E]",
    message: "text-[#78350F]",
    fileName: "text-[#92400E]",
    bar: "bg-[#D97706]",
  },
  info: {
    wrapper: "border-[#93C5FD] bg-[#F0F9FF]",
    icon: "bg-[#2563EB]",
    title: "text-[#1E40AF]",
    message: "text-[#1E3A8A]",
    fileName: "text-[#1E40AF]",
    bar: "bg-[#2563EB]",
  },
};

export type ToastProps = {
  id: string;
  title: string;
  /** Leave empty (with no `fileName`) for a compact one-row toast. */
  message?: string;
  variant?: ToastVariant;
  fileName?: string;
  duration?: number; // milliseconds, 0 means no auto-dismiss
  /** Optional inline action (e.g. "Undo"). Clicking it also dismisses the toast. */
  action?: { label: string; onClick: () => void };
  /** `false` hides the close button, for a toast that must stay until its caller hides it. */
  dismissible?: boolean;
  /**
   * Toasts with the same key are one toast: a repeat restarts its timer instead of stacking.
   * Defaults to variant + title + message.
   */
  dedupeKey?: string;
  /** How many times this toast was shown; repeats restart its timer (set by ToastProvider). */
  count?: number;
  /** Changes whenever the toast is shown again, restarting its timer (set by ToastProvider). */
  restartKey?: number;
  /** Behind a blocking overlay: the countdown pauses until it lifts (set by ToastProvider). */
  obscured?: boolean;
  onClose: (id: string) => void;
};

export const Toast = ({
  id,
  title,
  message,
  variant = "info",
  fileName,
  duration: durationProp,
  action,
  dismissible = true,
  count = 1,
  restartKey = 0,
  obscured = false,
  onClose,
}: ToastProps) => {
  const duration = durationProp ?? defaultToastDuration(variant);
  const [hovered, setHovered] = useState(false);
  const paused = hovered || obscured;
  const remainingRef = useRef(duration);

  // A repeat (restartKey) starts the full time again.
  useEffect(() => {
    remainingRef.current = duration;
  }, [duration, restartKey]);

  // Counts down only while not hovered or obscured, in step with the countdown bar.
  useEffect(() => {
    if (duration <= 0 || paused) return;
    const startedAt = Date.now();
    const timer = setTimeout(() => onClose(id), remainingRef.current);
    return () => {
      clearTimeout(timer);
      remainingRef.current = Math.max(0, remainingRef.current - (Date.now() - startedAt));
    };
  }, [id, duration, paused, onClose, restartKey]);

  const getIcon = () => {
    switch (variant) {
      case "delete":
        return <IconTrash aria-hidden />;
      case "error":
        return <IconAlertCircle aria-hidden />;
      case "success":
        return <IconCircleCheck aria-hidden />;
      case "warning":
        return <IconAlertTriangle aria-hidden />;
      default:
        return <IconInfoCircle aria-hidden />;
    }
  };

  const compact = !message && !fileName;
  const styles = VARIANT_STYLES[variant];

  const actionButton = action ? (
    compact ? (
      <button
        type="button"
        className="shrink-0 cursor-pointer rounded border-0 bg-transparent px-1.5 py-0.5 text-[13px] font-semibold text-[#b91c1c] hover:bg-[rgba(220,38,38,0.12)]"
        onClick={() => {
          action.onClick();
          onClose(id);
        }}
      >
        {action.label}
      </button>
    ) : (
      <Button
        type="ghost"
        size="small"
        onClick={() => {
          action.onClick();
          onClose(id);
        }}
      >
        {action.label}
      </Button>
    )
  ) : null;

  return (
    <div
      className={`animate-in slide-in-from-right relative flex overflow-hidden rounded-lg border shadow-[0_10px_15px_-3px_rgba(0,0,0,0.1),0_4px_6px_-2px_rgba(0,0,0,0.05)] duration-300 ${
        compact ? "items-center gap-2 px-3 py-2" : "items-start gap-3 p-4"
      } ${styles.wrapper}`}
      role={variant === "error" ? "alert" : "status"}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
    >
      <div
        className={`flex shrink-0 items-center justify-center rounded-full [&_svg]:text-white ${
          compact ? "h-5 w-5 [&_svg]:h-[13px] [&_svg]:w-[13px]" : "h-6 w-6 [&_svg]:h-4 [&_svg]:w-4"
        } ${styles.icon}`}
      >
        {getIcon()}
      </div>
      <div className="min-w-0 flex-1">
        <div
          className={`font-semibold ${
            compact ? "mb-0 text-[13px]" : "mb-1 text-sm"
          } ${styles.title}`}
        >
          {title}
          {count > 1 ? (
            <span
              className="ml-1.5 rounded-full bg-black/[0.08] px-1.5 text-[11px] font-semibold"
              aria-label={`Shown ${count} times`}
            >
              ×{count}
            </span>
          ) : null}
        </div>
        {message ? (
          <div className={`break-words text-[13px] leading-[1.5] ${styles.message}`}>{message}</div>
        ) : null}
        {fileName && (
          <div className={`mt-1 text-xs italic opacity-80 ${styles.fileName}`}>
            File: {fileName}
          </div>
        )}
        {compact ? null : actionButton}
      </div>
      {compact ? actionButton : null}
      {dismissible ? (
        <button
          type="button"
          className="flex h-5 w-5 shrink-0 cursor-pointer items-center justify-center border-0 bg-transparent p-0 opacity-50 transition-opacity duration-200 hover:opacity-100 [&_svg]:h-4 [&_svg]:w-4"
          onClick={() => onClose(id)}
          aria-label="Close notification"
        >
          <Icon type="Close" />
        </button>
      ) : null}
      {duration > 0 ? (
        <div
          key={restartKey}
          data-testid="toast-countdown"
          className={`toast-countdown-bar absolute right-0 bottom-0 left-0 h-[3px] origin-left opacity-50 ${styles.bar}`}
          style={{
            animation: `toast-countdown ${duration}ms linear forwards`,
            animationPlayState: paused ? "paused" : "running",
          }}
        />
      ) : null}
    </div>
  );
};

export type ToastListProps = ComponentPropsWithoutRef<"div"> & {
  $obscured?: boolean;
};

export const ToastList = ({ $obscured, className = "", children, ...rest }: ToastListProps) => (
  <div
    className={`fixed top-20 right-6 flex max-w-[420px] flex-col gap-3 transition-opacity duration-200 ease-out ${
      LAYER_CLASS.toast
    } ${$obscured ? "pointer-events-none opacity-60" : "pointer-events-auto opacity-100"} ${className}`}
    {...rest}
  >
    <style>
      {
        "@keyframes toast-countdown { from { transform: scaleX(1); } to { transform: scaleX(0); } } @media (prefers-reduced-motion: reduce) { .toast-countdown-bar { animation: none !important; } }"
      }
    </style>
    {children}
  </div>
);
