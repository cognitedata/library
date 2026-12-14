import type { ToolType } from "@/ornate/tools";

/** Longer help for tools that need it; tooltips only carry the tool name. */
export const TOOL_HINTS: Partial<Record<ToolType, string>> = {
  PATH: "Click to add points. Double-click or Enter to finish. Esc to cancel.",
  LINE: "Click to place the start, click again to place the end. Esc to cancel.",
};

/** A small, non-interactive pill at the top of the canvas explaining the active tool. */
export function CanvasToolHint({ activeTool }: { activeTool: ToolType }) {
  const hint = TOOL_HINTS[activeTool];
  if (!hint) return null;
  return (
    <div
      aria-live="polite"
      className="pointer-events-none fixed left-1/2 top-20 z-10 -translate-x-1/2 rounded-full bg-slate-900/85 px-3 py-1.5 text-xs text-white shadow-lg"
    >
      {hint}
    </div>
  );
}
