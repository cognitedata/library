import { LAYERS } from "@/utils/layers";
import { Button, Icon } from "@cognite/cogs.js";
import {
  IconAlertCircle,
  IconAlertTriangle,
  IconCircleCheck,
  IconInfoCircle,
  IconTrash,
} from "@tabler/icons-react";
import { useEffect, useRef, useState } from "react";
import styled, { keyframes } from "styled-components";

export type ToastVariant = "error" | "success" | "info" | "warning" | "delete";

/** How long a toast stays when the caller doesn't say: errors a little longer. */
export function defaultToastDuration(variant: ToastVariant): number {
  return variant === "error" ? 8000 : 6000;
}

const countdown = keyframes`
  from { transform: scaleX(1); }
  to { transform: scaleX(0); }
`;

const CountdownBar = styled.div<{ $variant: ToastVariant; $duration: number; $paused: boolean }>`
  position: absolute;
  left: 0;
  right: 0;
  bottom: 0;
  height: 3px;
  transform-origin: left center;
  background: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#DC2626";
      case "success":
        return "#16A34A";
      case "warning":
        return "#D97706";
      default:
        return "#2563EB";
    }
  }};
  opacity: 0.5;
  animation: ${countdown} ${(props) => props.$duration}ms linear forwards;
  animation-play-state: ${(props) => (props.$paused ? "paused" : "running")};

  @media (prefers-reduced-motion: reduce) {
    animation: none;
  }
`;

const RepeatBadge = styled.span`
  margin-left: 6px;
  padding: 0 6px;
  border-radius: 9999px;
  font-size: 11px;
  font-weight: 600;
  background: rgba(0, 0, 0, 0.08);
`;

const ToastContainer = styled.div<{ $obscured?: boolean }>`
  position: fixed;
  top: 80px;
  right: 24px;
  /* Below page overlays (LAYERS.overlay), so their backdrop blurs an obscured toast. */
  z-index: ${LAYERS.toast};
  display: flex;
  flex-direction: column;
  gap: 12px;
  max-width: 420px;
  opacity: ${(props) => (props.$obscured ? 0.6 : 1)};
  pointer-events: ${(props) => (props.$obscured ? "none" : "auto")};
  transition: opacity 0.2s ease-out;
`;

const ToastWrapper = styled.div<{ $variant: ToastVariant; $compact: boolean }>`
  position: relative;
  overflow: hidden;
  display: flex;
  align-items: ${(props) => (props.$compact ? "center" : "flex-start")};
  gap: ${(props) => (props.$compact ? "8px" : "12px")};
  padding: ${(props) => (props.$compact ? "8px 12px" : "16px")};
  background: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#FEF2F2";
      case "success":
        return "#F0FDF4";
      case "warning":
        return "#FFFBEB";
      default:
        return "#F0F9FF";
    }
  }};
  border: 1px solid ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#FCA5A5";
      case "success":
        return "#86EFAC";
      case "warning":
        return "#FDE68A";
      default:
        return "#93C5FD";
    }
  }};
  border-radius: 8px;
  box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1), 0 4px 6px -2px rgba(0, 0, 0, 0.05);
  animation: slideIn 0.3s ease-out;

  @keyframes slideIn {
    from {
      transform: translateX(100%);
      opacity: 0;
    }
    to {
      transform: translateX(0);
      opacity: 1;
    }
  }
`;

const IconWrapper = styled.div<{ $variant: ToastVariant; $compact: boolean }>`
  flex-shrink: 0;
  width: ${(props) => (props.$compact ? "20px" : "24px")};
  height: ${(props) => (props.$compact ? "20px" : "24px")};
  display: flex;
  align-items: center;
  justify-content: center;
  border-radius: 50%;
  background: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#DC2626";
      case "success":
        return "#16A34A";
      case "warning":
        return "#D97706";
      default:
        return "#2563EB";
    }
  }};
  
  svg {
    width: ${(props) => (props.$compact ? "13px" : "16px")};
    height: ${(props) => (props.$compact ? "13px" : "16px")};
    color: white;
  }
`;

const Content = styled.div`
  flex: 1;
  min-width: 0;
`;

const Title = styled.div<{ $variant: ToastVariant; $compact: boolean }>`
  font-weight: 600;
  font-size: ${(props) => (props.$compact ? "13px" : "14px")};
  margin-bottom: ${(props) => (props.$compact ? "0" : "4px")};
  color: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#991B1B";
      case "success":
        return "#166534";
      case "warning":
        return "#92400E";
      default:
        return "#1E40AF";
    }
  }};
`;

const Message = styled.div<{ $variant: ToastVariant }>`
  font-size: 13px;
  line-height: 1.5;
  color: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#7F1D1D";
      case "success":
        return "#14532D";
      case "warning":
        return "#78350F";
      default:
        return "#1E3A8A";
    }
  }};
  word-wrap: break-word;
`;

const CompactAction = styled.button<{ $variant: ToastVariant }>`
  flex-shrink: 0;
  background: none;
  border: none;
  cursor: pointer;
  padding: 2px 6px;
  border-radius: 4px;
  font-size: 13px;
  font-weight: 600;
  color: #b91c1c;

  &:hover {
    background: rgba(220, 38, 38, 0.12);
  }
`;

const CloseButton = styled.button`
  flex-shrink: 0;
  background: none;
  border: none;
  cursor: pointer;
  padding: 0;
  width: 20px;
  height: 20px;
  display: flex;
  align-items: center;
  justify-content: center;
  opacity: 0.5;
  transition: opacity 0.2s;

  &:hover {
    opacity: 1;
  }

  svg {
    width: 16px;
    height: 16px;
  }
`;

const FileName = styled.div<{ $variant: ToastVariant }>`
  font-size: 12px;
  font-style: italic;
  margin-top: 4px;
  color: ${(props) => {
    switch (props.$variant) {
      case "error":
      case "delete":
        return "#991B1B";
      case "success":
        return "#166534";
      case "warning":
        return "#92400E";
      default:
        return "#1E40AF";
    }
  }};
  opacity: 0.8;
`;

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

  const actionButton = action ? (
    compact ? (
      <CompactAction
        type="button"
        $variant={variant}
        onClick={() => {
          action.onClick();
          onClose(id);
        }}
      >
        {action.label}
      </CompactAction>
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
    <ToastWrapper
      $variant={variant}
      $compact={compact}
      role={variant === "error" ? "alert" : "status"}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
    >
      <IconWrapper $variant={variant} $compact={compact}>
        {getIcon()}
      </IconWrapper>
      <Content>
        <Title $variant={variant} $compact={compact}>
          {title}
          {count > 1 ? (
            <RepeatBadge aria-label={`Shown ${count} times`}>×{count}</RepeatBadge>
          ) : null}
        </Title>
        {message ? <Message $variant={variant}>{message}</Message> : null}
        {fileName && <FileName $variant={variant}>File: {fileName}</FileName>}
        {compact ? null : actionButton}
      </Content>
      {compact ? actionButton : null}
      {dismissible ? (
        <CloseButton onClick={() => onClose(id)} aria-label="Close notification">
          <Icon type="Close" />
        </CloseButton>
      ) : null}
      {duration > 0 ? (
        <CountdownBar
          key={restartKey}
          data-testid="toast-countdown"
          $variant={variant}
          $duration={duration}
          $paused={paused}
        />
      ) : null}
    </ToastWrapper>
  );
};

export const ToastList = styled(ToastContainer)``;
