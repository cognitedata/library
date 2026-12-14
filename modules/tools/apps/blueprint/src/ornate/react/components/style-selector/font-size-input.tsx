import { Input } from "@cognite/cogs.js";
import { useEffect, useState } from "react";

export const MIN_FONT_SIZE = 1;
export const MAX_FONT_SIZE = 400;

/** The font size a typed value stands for, or undefined while it is not a usable number. */
export const parseFontSize = (value: string): number | undefined => {
  if (value.trim() === "") return undefined;
  const size = Number(value);
  return Number.isFinite(size) && size >= MIN_FONT_SIZE && size <= MAX_FONT_SIZE ? size : undefined;
};

type FontSizeInputProps = {
  value: string | number;
  onChange: (fontSize: string) => void;
};

/**
 * Keeps what the user types (so clearing the box to retype does not snap back) and only reports
 * sizes that are valid numbers; an invalid entry is flagged instead of being written to the text.
 */
export const FontSizeInput = ({ value, onChange }: FontSizeInputProps) => {
  const [draft, setDraft] = useState(String(value));

  useEffect(() => {
    setDraft((current) => (parseFontSize(current) === Number(value) ? current : String(value)));
  }, [value]);

  const invalid = parseFontSize(draft) === undefined;

  return (
    <div className="w-full min-w-0">
      <Input
        fullWidth
        aria-label="Font size"
        type="number"
        min={MIN_FONT_SIZE}
        max={MAX_FONT_SIZE}
        value={draft}
        status={invalid ? "critical" : undefined}
        onChange={(e) => {
          setDraft(e.target.value);
          const size = parseFontSize(e.target.value);
          if (size !== undefined) onChange(String(size));
        }}
        onBlur={() => {
          if (invalid) setDraft(String(value));
        }}
      />
    </div>
  );
};
