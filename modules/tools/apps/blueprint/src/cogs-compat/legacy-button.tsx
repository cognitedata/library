import { Button as CogsButton } from "@cognite/cogs-real";
import {
  type ComponentProps,
  type MouseEvent,
  type ReactElement,
  type ReactNode,
  forwardRef,
} from "react";
import { resolveIconElement } from "./icon-map";

type LegacyButtonType =
  | "primary"
  | "secondary"
  | "tertiary"
  | "ghost"
  | "ghost-accent"
  | "ghost-destructive"
  | "ghost-danger"
  | "destructive"
  | "danger"
  | "link";

type LegacyButtonProps = Omit<ComponentProps<typeof CogsButton>, "type" | "icon"> & {
  type?: LegacyButtonType;
  icon?: string | ReactElement | null;
  block?: boolean;
  unstyled?: boolean;
  /** Said to screen readers while `loading` ("Importing…"); the visible label never changes. */
  busyLabel?: string;
};

/** Class of the spinner a busy button draws over its hidden content (style.css). */
export const BUTTON_SPINNER_CLASS = "legacy-button-spinner";

const blockClick = (event: MouseEvent<HTMLButtonElement>) => {
  // Also cancels a form submission a click (or Enter in a field) would start.
  event.preventDefault();
  event.stopPropagation();
};

const textOf = (children: ReactNode): string | undefined =>
  typeof children === "string" || typeof children === "number" ? String(children) : undefined;

function mapButtonType(type?: LegacyButtonType): ComponentProps<typeof CogsButton>["type"] {
  switch (type) {
    case "danger":
      return "destructive";
    case "ghost-danger":
      return "ghost-destructive";
    case "link":
      return "ghost-accent";
    default:
      return type as ComponentProps<typeof CogsButton>["type"];
  }
}

/**
 * Cogs button with one app-wide rule: a busy button (`loading`) never changes size. Cogs would add
 * a spinner beside the label, so the button grew; here the content stays where it is, invisible,
 * and the spinner is drawn over it (`data-busy`, style.css). Call sites pass `loading` and
 * `busyLabel` and keep the same label; they never swap it for "Saving…".
 *
 * While busy the button is `aria-disabled` and `aria-busy` and ignores clicks (and the form submit
 * they would start), but it keeps its own colours and its focus: the grey disabled look would
 * read as "not allowed" rather than "working".
 */
export const Button = forwardRef<HTMLButtonElement, LegacyButtonProps>(function Button(
  {
    type,
    icon,
    block,
    unstyled: _unstyled,
    style,
    loading,
    busyLabel,
    disabled,
    onClick,
    children,
    ...rest
  },
  ref
) {
  const busy = Boolean(loading);
  const resolvedIcon =
    typeof icon === "string" ? resolveIconElement(icon) : icon === null ? undefined : icon;
  const hasContent = children !== undefined && children !== null && children !== false;
  // An icon-only button shows the spinner in place of its icon: same 16 px, same padding.
  const shownIcon =
    busy && !hasContent && resolvedIcon ? resolveIconElement("Loader") : resolvedIcon;
  const spokenBusyLabel = busyLabel ?? textOf(children);

  const content = hasContent ? (
    <>
      {/* `contents` keeps the label's layout exactly as Cogs lays out its children. */}
      <span className="contents" aria-hidden={busy && spokenBusyLabel ? true : undefined}>
        {children}
      </span>
      {busy ? (
        <span className={BUTTON_SPINNER_CLASS} aria-hidden>
          {resolveIconElement("Loader")}
        </span>
      ) : null}
      {busy && spokenBusyLabel ? <span className="sr-only">{spokenBusyLabel}</span> : null}
    </>
  ) : (
    children
  );

  const buttonProps = {
    ...rest,
    type: mapButtonType(type),
    icon: shownIcon ?? undefined,
    disabled: busy ? false : disabled,
    onClick: busy ? blockClick : onClick,
    style: block ? { width: "100%", ...style } : style,
    children: content,
    ...(busy ? { "aria-disabled": true, "aria-busy": true, "data-busy": "" } : {}),
  } as ComponentProps<typeof CogsButton>;

  return <CogsButton {...buttonProps} ref={ref} />;
});

Button.displayName = "Button";
