import { cn } from "@/utils/ui";
import { useMemo } from "react";

export type ReportMarkdownEditorProps = {
  value: string;
  onChange: (next: string) => void;
  disabled?: boolean;
  className?: string;
};

export function ReportMarkdownEditor({
  value,
  onChange,
  disabled,
  className,
}: ReportMarkdownEditorProps) {
  const words = useMemo(
    () => (value.trim().length ? value.trim().split(/\s+/).filter(Boolean).length : 0),
    [value]
  );

  return (
    <div className={cn("flex min-h-0 flex-1 flex-col gap-2", className)}>
      <textarea
        className="min-h-[280px] flex-1 resize-none rounded-md border border-border bg-background p-3 font-mono text-sm leading-relaxed text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-60"
        value={value}
        onChange={(e) => onChange(e.target.value)}
        disabled={disabled}
        spellCheck
        aria-label="Technical editor for report text and formatting symbols"
      />
      <div className="text-right text-xs text-muted-foreground">{words} words</div>
    </div>
  );
}
