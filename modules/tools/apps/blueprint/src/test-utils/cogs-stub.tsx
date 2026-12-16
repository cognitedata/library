import {
  type CSSProperties,
  Children,
  type ElementType,
  Fragment,
  type ReactElement,
  type ReactNode,
  createElement,
  useState,
} from "react";
/**
 * Vitest-only stub for `@cognite/cogs.js` (UMD + `require("@mui/...")` breaks in node).
 * The real package is used in Vite dev/build — this file is only resolved via `vitest.config` alias.
 */
import { Colors } from "../cogs-compat/legacy-colors";

/** Props Cognite passes that are not valid on native DOM nodes — strip before spread. */
const COGS_DOM_BLOCKLIST = new Set([
  "loading",
  "icon",
  "alignItems",
  "justifyContent",
  "gap",
  "direction",
  "block",
  "asChild",
  "level",
  "visible",
  "open",
]);

/* eslint-disable @typescript-eslint/no-explicit-any -- test double */
function stripCogsProps(rest: Record<string, any>): Record<string, any> {
  const out: Record<string, any> = {};
  for (const [k, v] of Object.entries(rest)) {
    if (!COGS_DOM_BLOCKLIST.has(k)) out[k] = v;
  }
  return out;
}

function el(name: string, tag: ElementType = "div") {
  return function Stub(props: Record<string, any>) {
    const { children, style, ...rest } = props;
    return createElement(
      tag,
      { "data-cogs-stub": name, style: style as CSSProperties, ...stripCogsProps(rest) },
      children
    );
  };
}

export function Flex(props: Record<string, any>) {
  const { children, style, alignItems, justifyContent, gap, direction, ...rest } = props;
  const flexStyle: CSSProperties = {
    display: "flex",
    ...(direction === "column" ? { flexDirection: "column" as const } : {}),
    ...(alignItems != null ? { alignItems } : {}),
    ...(justifyContent != null ? { justifyContent } : {}),
    ...(gap != null
      ? { gap: typeof gap === "number" ? `${gap}px` : (gap as string | number) }
      : {}),
    ...(style as CSSProperties),
  };
  return createElement(
    "div",
    { "data-cogs-stub": "Flex", style: flexStyle, ...stripCogsProps(rest) },
    children
  );
}

/** Follows the Button shim: a busy button keeps its label, is aria-busy and ignores clicks. */
export function Button(props: Record<string, any>) {
  const { children, style, loading, icon, type, busyLabel, onClick, disabled, ...rest } = props;
  const busy = loading === true;
  return createElement(
    "button",
    {
      type: type ?? "button",
      "data-cogs-stub": "Button",
      style: style as CSSProperties,
      ...stripCogsProps(rest),
      disabled: busy ? undefined : disabled,
      onClick: busy ? undefined : onClick,
      ...(busy
        ? {
            "aria-busy": true,
            "aria-disabled": true,
            "data-busy": "",
            "data-busy-label": busyLabel,
          }
        : {}),
    },
    children
  );
}

export const Checkbox = el("Checkbox", "input");
export const Collapse = el("Collapse");
export const Divider = el("Divider", "hr");
export const Drawer = el("Drawer");
export function Dropdown(props: Record<string, any>) {
  const { children, content, style, ...rest } = props;
  return createElement(
    "div",
    { "data-cogs-stub": "Dropdown", style: style as CSSProperties, ...stripCogsProps(rest) },
    children,
    content
  );
}
export const Graphic = el("Graphic");
export const Icon = () => createElement("span", { "data-cogs-stub": "Icon" });
export const Input = el("Input", "input");
export const Label = el("Label", "label");
/** Stub of `Menu.Submenu`: the row label followed by its (always rendered) content. */
function Submenu(props: Record<string, any>) {
  const { children, content, disabled, disabledReason, ...rest } = props;
  return createElement(
    "div",
    {
      "data-cogs-stub": "Menu.Submenu",
      "aria-disabled": disabled || disabledReason ? true : undefined,
      "data-disabled-reason": disabledReason || undefined,
      ...stripCogsProps(rest),
    },
    children,
    // Like the real one: a disabled submenu never opens.
    disabled || disabledReason ? null : content
  );
}
/** Stub of `Menu.Item`; a destructive row is flagged with `data-destructive`. */
function MenuItem(props: Record<string, any>) {
  const { children, destructive, disabledReason, ...rest } = props;
  return createElement(
    "div",
    {
      "data-cogs-stub": "Menu.Item",
      "data-destructive": destructive ? "true" : undefined,
      ...(disabledReason
        ? { disabled: true, "aria-disabled": true, "data-disabled-reason": disabledReason }
        : {}),
      ...stripCogsProps(rest),
    },
    children
  );
}
export const Menu = Object.assign(el("Menu"), {
  Header: el("Menu.Header"),
  Item: MenuItem,
  Divider: el("Menu.Divider", "hr"),
  Footer: el("Menu.Footer"),
  Submenu: Submenu,
});
export function Modal(props: Record<string, any>) {
  const {
    children,
    open,
    visible,
    footer,
    title,
    width: _w,
    onCancel,
    onOk,
    okText = "OK",
    cancelText = "Cancel",
    ...rest
  } = props;
  const show = Boolean(open ?? visible);
  if (!show) return null;
  const footerNodes = Array.isArray(footer) ? footer : footer != null ? [footer] : [];
  const defaultFooter =
    onOk || onCancel
      ? [
          onCancel
            ? createElement(
                "button",
                { key: "cancel", type: "button", onClick: onCancel },
                cancelText
              )
            : null,
          onOk
            ? createElement("button", { key: "ok", type: "button", onClick: onOk }, okText)
            : null,
        ].filter(Boolean)
      : [];
  const resolvedFooter = footerNodes.length > 0 ? footerNodes : defaultFooter;
  return createElement(
    "div",
    { "data-cogs-stub": "Modal", ...stripCogsProps(rest) },
    title != null ? createElement("h2", { "data-cogs-stub": "ModalTitle" }, title) : null,
    children,
    resolvedFooter.length > 0
      ? createElement("div", { "data-cogs-stub": "ModalFooter" }, ...resolvedFooter)
      : null
  );
}
export const NumberInput = el("NumberInput", "input");
export const Overline = el("Overline", "span");
export const Popconfirm = el("Popconfirm");
export const RangeSlider = el("RangeSlider", "input");
function selectValueToString(v: unknown): string {
  if (v == null || v === "") return "";
  if (
    typeof v === "object" &&
    v !== null &&
    "value" in v &&
    typeof (v as { value: unknown }).value === "string"
  ) {
    return (v as { value: string }).value;
  }
  return String(v);
}

export function Select(props: Record<string, any>) {
  const { options, value, onChange, placeholder, children, id, disabled, ...rest } = props;
  const stringValue = selectValueToString(value);
  const opts = Array.isArray(options) ? options : [];
  const selected = opts.find((o: { value: string }) => String(o.value) === stringValue);
  const selectedLabel = selected?.label ?? (stringValue || undefined);
  const [open, setOpen] = useState(false);

  return createElement(
    "div",
    { id, "data-cogs-stub": "Select", ...stripCogsProps(rest) },
    createElement(
      "button",
      {
        type: "button",
        disabled,
        onClick: () => setOpen((isOpen) => !isOpen),
      },
      selectedLabel ?? placeholder ?? "—"
    ),
    open
      ? opts.map((o: { value: string; label?: string }) =>
          createElement(
            "div",
            {
              key: String(o.value),
              role: "option",
              onClick: () => {
                if (!disabled) {
                  onChange?.(o);
                  setOpen(false);
                }
              },
            },
            o.label ?? o.value
          )
        )
      : null,
    children
  );
}
function SegmentedControlButton(_props: { children?: ReactNode }) {
  return null;
}
/** Renders each `SegmentedControl.Button` child as a pressable button keyed like the real one. */
function SegmentedControlStub(props: {
  currentKey?: string;
  onButtonClicked?: (key: string) => void;
  children?: ReactNode;
}) {
  const { currentKey, onButtonClicked, children } = props;
  return createElement(
    "div",
    { "data-cogs-stub": "SegmentedControl" },
    Children.map(children, (child) => {
      const button = child as ReactElement<{ children?: ReactNode }>;
      const key = String(button.key);
      return createElement(
        "button",
        {
          type: "button",
          key,
          "aria-pressed": key === currentKey,
          onClick: () => onButtonClicked?.(key),
        },
        button.props.children
      );
    })
  );
}
export const SegmentedControl = Object.assign(SegmentedControlStub, {
  Button: SegmentedControlButton,
});
export const Switch = (p: Record<string, any>) => {
  const { children: _children, onChange, checked, ...rest } = p;
  return createElement("input", {
    type: "checkbox",
    "data-cogs-stub": "Switch",
    checked: Boolean(checked),
    onChange: (e: { target: { checked: boolean } }) => onChange?.(e.target.checked),
    ...stripCogsProps(rest),
  });
};
export const Textarea = el("Textarea", "textarea");
export const Title = el("Title", "h2");
export const Tooltip = ({ children }: { children?: ReactNode }) =>
  createElement(Fragment, null, children);

export { Colors };

export const toast = {
  show: () => {},
  error: () => {},
  success: () => {},
};

export type CollapsePanelProps = Record<string, unknown>;
export type IconType = string;

const _default = {};
export default _default;
