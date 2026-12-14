import { useBlockingSurface } from "@/utils/blocking-surfaces";
import { Modal as CogsModal } from "@cognite/cogs-real";
import type { ComponentProps, ReactNode } from "react";
import { useId } from "react";

type LegacyModalProps = ComponentProps<typeof CogsModal> & {
  width?: number;
  footer?: ReactNode;
  /**
   * "confirm" stacks above other modals (LAYERS.confirm). "blocking" stacks above the page
   * loading/error overlays (LAYERS.blockingDialog): only for dialogs that must be answered while
   * an overlay may be up.
   */
  layer?: ModalLayer;
};

export type ModalLayer = "modal" | "confirm" | "blocking";

/** Marks a confirm dialog; style.css lifts it and its backdrop to the confirm layer. */
export const CONFIRM_DIALOG_CLASS = "blueprint-confirm-dialog";

/** Marks a must-answer dialog; style.css lifts it and its backdrop above the page overlays. */
export const BLOCKING_DIALOG_CLASS = "blueprint-blocking-dialog";

const LAYER_DIALOG_CLASS: Record<ModalLayer, string | undefined> = {
  modal: undefined,
  confirm: CONFIRM_DIALOG_CLASS,
  blocking: BLOCKING_DIALOG_CLASS,
};

type ModalSize = NonNullable<ComponentProps<typeof CogsModal>["size"]>;

const MODAL_WIDTH_PRESETS: ReadonlyArray<{ size: ModalSize; width: number }> = [
  { size: "x-small", width: 264 },
  { size: "small", width: 400 },
  { size: "medium", width: 620 },
  { size: "large", width: 840 },
  { size: "x-large", width: 1380 },
];

export function resolveModalSizeFromWidth(width: number): ModalSize {
  return MODAL_WIDTH_PRESETS.reduce((closest, preset) =>
    Math.abs(width - preset.width) < Math.abs(width - closest.width) ? preset : closest
  ).size;
}

export function Modal({
  width,
  footer,
  children,
  hideFooter,
  size,
  className,
  layer = "modal",
  ...rest
}: LegacyModalProps) {
  // Every open modal is a blocking surface: cards hide and canvas shortcuts stop while it is up.
  useBlockingSurface(Boolean(rest.visible), layer);
  const hasCustomFooter = footer !== undefined;
  const resolvedSize = size ?? (width != null ? resolveModalSizeFromWidth(width) : undefined);
  const widthClassId = useId().replace(/:/g, "");
  const explicitWidthClass = width != null ? `cogs-compat-modal-width-${widthClassId}` : undefined;

  const modalProps = {
    ...rest,
    className:
      [className, explicitWidthClass, LAYER_DIALOG_CLASS[layer]].filter(Boolean).join(" ") ||
      undefined,
    size: resolvedSize,
    hideFooter: hasCustomFooter ? true : hideFooter,
    children: (
      <>
        {children}
        {hasCustomFooter && footer !== null ? (
          <div className="flex justify-end gap-2 px-6 py-4">{footer}</div>
        ) : null}
      </>
    ),
  };

  return (
    <>
      {width != null && explicitWidthClass ? (
        <style>{`.${explicitWidthClass} { width: ${width}px !important; max-width: calc(100% - 32px); }`}</style>
      ) : null}
      <CogsModal {...(modalProps as ComponentProps<typeof CogsModal>)} />
    </>
  );
}
