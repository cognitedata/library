type ToastPayload = {
  title?: string;
  message: string;
  variant?: "error" | "success" | "info" | "warning";
};

type ToastHandler = ((payload: ToastPayload) => void) | null;

let toastHandler: ToastHandler = null;

export function registerCogsToastHandler(handler: ToastHandler) {
  toastHandler = handler;
}

export const toast = {
  error(message: string) {
    toastHandler?.({ message, variant: "error" });
  },
  success(message: string) {
    toastHandler?.({ message, variant: "success" });
  },
  info(message: string) {
    toastHandler?.({ message, variant: "info" });
  },
  warning(message: string) {
    toastHandler?.({ message, variant: "warning" });
  },
};
