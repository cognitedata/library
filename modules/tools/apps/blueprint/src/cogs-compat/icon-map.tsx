import {
  IconAlertTriangle,
  IconArrowBackUp,
  IconArrowForwardUp,
  IconArrowLeft,
  IconArrowsMove,
  IconCaretDown,
  IconCaretUp,
  IconCertificate,
  IconChartLine,
  IconCheck,
  IconChevronDown,
  IconChevronLeft,
  IconChevronRight,
  IconChevronUp,
  IconCircle,
  IconClipboard,
  IconClipboardCheck,
  IconCopy,
  IconCut,
  IconDeviceFloppy,
  IconDots,
  IconDownload,
  IconExclamationMark,
  IconExternalLink,
  IconEye,
  IconEyeOff,
  IconFileText,
  IconFiles,
  IconFlask,
  IconFocusCentered,
  IconFolder,
  IconFrame,
  IconFunction,
  IconHandStop,
  IconHierarchy2,
  IconHighlight,
  IconInfoCircle,
  IconLine,
  IconLink,
  IconList,
  IconLoader2,
  IconLock,
  IconLockOpen,
  IconMessageCircle,
  IconMinus,
  IconPalette,
  IconPencil,
  IconPlus,
  IconPoint,
  IconPointer,
  IconPolygon,
  IconRefresh,
  IconRestore,
  IconSearch,
  IconSettings,
  IconShape,
  IconStack,
  IconStack2,
  IconStackBack,
  IconStackBackward,
  IconStackForward,
  IconStackFront,
  IconTag,
  IconTextRecognition,
  IconTrash,
  IconTypography,
  IconUpload,
  IconUsers,
  IconVectorBezierCircle,
  IconX,
} from "@tabler/icons-react";
import type { CSSProperties, ComponentType } from "react";

/**
 * Single icon library for the whole app: Tabler. 16px, stroke 1.75 unless a caller overrides size.
 * Names are the (legacy) string names callers already use, plus the action names added for the
 * canvas (Undo, Arrange, ...). Several legacy names alias the same glyph (Cursor/Select/Pointer).
 */
type IconComponent = ComponentType<{ size?: number; className?: string; style?: CSSProperties }>;

type TablerComponent = ComponentType<{
  size?: number | string;
  stroke?: number | string;
  className?: string;
  style?: CSSProperties;
}>;

export const ICON_SIZE = 16;
export const ICON_STROKE = 1.75;

const tabler = (Glyph: TablerComponent, extraClassName?: string): IconComponent => {
  const Wrapped: IconComponent = ({ size = ICON_SIZE, className, style }) => (
    <Glyph
      size={size}
      stroke={ICON_STROKE}
      className={[extraClassName, className].filter(Boolean).join(" ") || undefined}
      style={style}
    />
  );
  return Wrapped;
};

/** Exported for tests / Storybook: the Tabler glyph behind each icon name. */
export const ICON_GLYPHS: Record<string, TablerComponent> = {
  Add: IconPlus,
  Arrange: IconStack2,
  ArrowLeft: IconArrowLeft,
  Assets: IconHierarchy2,
  BringForward: IconStackForward,
  BringToFront: IconStackFront,
  CaretDown: IconCaretDown,
  CaretUp: IconCaretUp,
  Certificate: IconCertificate,
  Checkmark: IconCheck,
  ChevronDown: IconChevronDown,
  ChevronDownLarge: IconChevronDown,
  ChevronLeft: IconChevronLeft,
  ChevronLeftSmall: IconChevronLeft,
  ChevronRight: IconChevronRight,
  ChevronUp: IconChevronUp,
  Circle: IconCircle,
  Close: IconX,
  CloseLarge: IconX,
  ColorPalette: IconPalette,
  Comment: IconMessageCircle,
  Copy: IconCopy,
  Cursor: IconPointer,
  Cut: IconCut,
  Delete: IconTrash,
  Document: IconFileText,
  Documents: IconFiles,
  Dot: IconPoint,
  Download: IconDownload,
  Edit: IconPencil,
  EllipsisHorizontal: IconDots,
  ExclamationMark: IconExclamationMark,
  Experiment: IconFlask,
  ExternalLink: IconExternalLink,
  EyeHide: IconEyeOff,
  EyeShow: IconEye,
  Folder: IconFolder,
  FrameTool: IconFrame,
  Function: IconFunction,
  Grab: IconHandStop,
  Hand: IconHandStop,
  Highlighter: IconHighlight,
  Info: IconInfoCircle,
  Layers: IconStack,
  Line: IconLine,
  Link: IconLink,
  List: IconList,
  Loader: IconLoader2,
  Lock: IconLock,
  Minus: IconMinus,
  Move: IconArrowsMove,
  Paste: IconClipboard,
  Plus: IconPlus,
  Pointer: IconPointer,
  Polygon: IconPolygon,
  Recenter: IconFocusCentered,
  Redo: IconArrowForwardUp,
  Refresh: IconRefresh,
  Restore: IconRestore,
  Save: IconDeviceFloppy,
  Search: IconSearch,
  Select: IconPointer,
  Settings: IconSettings,
  SendBackward: IconStackBackward,
  SendToBack: IconStackBack,
  ShowHide: IconEye,
  Split: IconFiles,
  Tag: IconTag,
  Text: IconTypography,
  Timeseries: IconChartLine,
  Undo: IconArrowBackUp,
  Unlock: IconLockOpen,
  Upload: IconUpload,
  ToolCircle: IconVectorBezierCircle,
  ToolHand: IconHandStop,
  ToolLine: IconLine,
  ToolPath: IconPolygon,
  ToolRect: IconShape,
  ToolSelect: IconPointer,
  ToolText: IconTextRecognition,
  Users: IconUsers,
  VectorLine: IconLine,
  Warning: IconAlertTriangle,
  WorkOrders: IconClipboardCheck,
};

const ICON_MAP: Record<string, IconComponent> = Object.fromEntries(
  Object.entries(ICON_GLYPHS).map(([name, Glyph]) => [
    name,
    // The legacy loader spun on its own; Tabler's does not.
    tabler(Glyph, name === "Loader" ? "animate-spin" : undefined),
  ])
);

/** v7 `IconType` — string icon names used across Blueprint / ornate. */
export type IconType = keyof typeof ICON_MAP | (string & {});

export function resolveIconElement(
  name?: string | null,
  props?: { size?: number; className?: string; style?: CSSProperties }
) {
  if (!name) return undefined;
  const IconComponent = ICON_MAP[name];
  if (!IconComponent) {
    return <span aria-hidden data-unknown-icon={name} />;
  }
  return <IconComponent size={props?.size} className={props?.className} style={props?.style} />;
}
