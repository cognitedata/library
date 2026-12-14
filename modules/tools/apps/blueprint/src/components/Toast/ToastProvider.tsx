import { registerCogsToastHandler } from "@/cogs-compat/toast";
import { useBlockingSurface, useToastsObscured } from "@/utils/blocking-surfaces";
import type React from "react";
import { useEffect } from "react";
import { createContext, useCallback, useContext, useMemo, useRef, useState } from "react";
import { Toast, ToastList, type ToastProps } from "./Toast";

type ShowToastOptions = Omit<ToastProps, "id" | "onClose" | "count" | "restartKey" | "obscured">;

type ToastContextType = {
  showToast: (toast: ShowToastOptions) => string;
  hideToast: (id: string) => void;
};

const ToastContext = createContext<ToastContextType | undefined>(undefined);

export const useToast = () => {
  const context = useContext(ToastContext);
  if (!context) {
    throw new Error("useToast must be used within ToastProvider");
  }
  return context;
};

/** Like `useToast` but returns undefined outside a provider (components that must also work in tests/embeds). */
export const useOptionalToast = () => useContext(ToastContext);

/**
 * While the calling component is mounted (and `active`), it is a page overlay: toasts drop behind
 * it, render subdued and stop counting down, and it blocks the page like any other surface.
 */
export const useObscureToasts = (active = true) => {
  useBlockingSurface(active, "overlay");
};

type StoredToast = Omit<ToastProps, "onClose"> & { key: string };

function toastKey(toast: ShowToastOptions): string {
  return toast.dedupeKey ?? `${toast.variant ?? "info"}|${toast.title}|${toast.message ?? ""}`;
}

export const ToastProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [toasts, setToasts] = useState<StoredToast[]>([]);
  // Updated in step with every change (not on render), so calls in the same tick see each other
  // and the id `showToast` returns is always the one stored.
  const toastsRef = useRef(toasts);

  const commit = useCallback((next: StoredToast[]) => {
    toastsRef.current = next;
    setToasts(next);
  }, []);

  // The same toast again restarts the one already showing instead of stacking a copy.
  const showToast = useCallback(
    (toast: ShowToastOptions) => {
      const key = toastKey(toast);
      const prev = toastsRef.current;
      const index = prev.findIndex((t) => t.key === key);
      if (index === -1) {
        const id = `toast-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
        commit([...prev, { ...toast, id, key, count: 1, restartKey: Date.now() }]);
        return id;
      }
      const existing = prev[index];
      const next = [...prev];
      next[index] = {
        ...existing,
        ...toast,
        id: existing.id,
        key,
        count: (existing.count ?? 1) + 1,
        restartKey: Date.now(),
      };
      commit(next);
      return existing.id;
    },
    [commit]
  );

  const hideToast = useCallback(
    (id: string) => {
      const prev = toastsRef.current;
      if (!prev.some((toast) => toast.id === id)) return;
      commit(prev.filter((toast) => toast.id !== id));
    },
    [commit]
  );

  const ctxValue = useMemo(() => ({ showToast, hideToast }), [showToast, hideToast]);

  useEffect(() => {
    // Cogs-style `toast.error("…")` carries a single line: show it as the title, like every
    // other one-line toast, instead of an empty title above a message.
    registerCogsToastHandler(({ message, variant, title }) => {
      showToast(
        title
          ? { title, message, variant: variant ?? "info" }
          : { title: message, variant: variant ?? "info" }
      );
    });
    return () => registerCogsToastHandler(null);
  }, [showToast]);

  const obscured = useToastsObscured();

  return (
    <ToastContext.Provider value={ctxValue}>
      {children}
      <ToastList $obscured={obscured} data-obscured={obscured || undefined}>
        {toasts.map(({ key: _key, ...toast }) => (
          <Toast key={toast.id} {...toast} obscured={obscured} onClose={hideToast} />
        ))}
      </ToastList>
    </ToastContext.Provider>
  );
};
