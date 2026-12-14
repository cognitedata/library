import { Button, Tooltip } from "@cognite/cogs.js";
import { IconCircleOff } from "@tabler/icons-react";

import {
  NoOutlineOption,
  ThicknessCell,
  ThicknessOption,
  ThicknessSliderWrapper,
} from "./elements";

/** 3 is the outline width of annotation boxes. */
const THICKNESS_OPTIONS = [3, 8, 12, 16, 20, 24];
const NO_OUTLINE = 0;

const MIN_DOT_PX = 8;
const MAX_DOT_PX = 20;

/**
 * Dot size on screen, growing evenly from 8 to 20 px over the option list. It does not follow
 * the stored width (a 24 px outline would swamp a 220 px popup); only the order matters.
 */
export const getDotDiameter = (width: number): number => {
  const index = THICKNESS_OPTIONS.indexOf(width);
  const steps = THICKNESS_OPTIONS.length - 1;
  return Math.round(MIN_DOT_PX + ((MAX_DOT_PX - MIN_DOT_PX) * Math.max(index, 0)) / steps);
};

/** Lines and paths have no 0 (it would make them invisible); shapes may have no outline. */
export const getThicknessOptions = (allowNone: boolean): number[] =>
  allowNone ? [NO_OUTLINE, ...THICKNESS_OPTIONS] : THICKNESS_OPTIONS;

/** The option one step thinner or thicker than `thickness`, which may itself be off the list. */
export const stepThickness = (
  options: readonly number[],
  thickness: number,
  direction: "thinner" | "thicker"
): number | undefined =>
  direction === "thinner"
    ? [...options].reverse().find((opt) => opt < thickness)
    : options.find((opt) => opt > thickness);

export const ThicknessSlider = ({
  thickness,
  onThicknessChange,
  color,
  allowNone = false,
  disabled = false,
}: {
  thickness: number;
  onThicknessChange: (next: number) => void;
  color: string;
  /** Offer "No outline" (0) as the first option. */
  allowNone?: boolean;
  /** Dim the row and ignore input; the caller explains why (e.g. with a DisabledReasonTooltip). */
  disabled?: boolean;
}) => {
  const options = getThicknessOptions(allowNone);
  const thinner = stepThickness(options, thickness, "thinner");
  const thicker = stepThickness(options, thickness, "thicker");
  return (
    <ThicknessSliderWrapper $disabled={disabled} aria-disabled={disabled || undefined}>
      <ThicknessCell>
        <Tooltip content="Thinner">
          <Button
            type="ghost"
            icon="Minus"
            aria-label="Thinner"
            size="small"
            disabled={disabled || thinner === undefined}
            onClick={() => thinner !== undefined && onThicknessChange(thinner)}
          />
        </Tooltip>
      </ThicknessCell>
      {options.map((opt) => (
        <ThicknessCell key={opt}>
          {opt === NO_OUTLINE ? (
            <Tooltip content="No outline">
              <NoOutlineOption
                type="button"
                aria-label="No outline"
                aria-pressed={thickness === opt}
                disabled={disabled}
                $isSelected={thickness === opt}
                onClick={() => onThicknessChange(opt)}
              >
                <IconCircleOff size={16} />
              </NoOutlineOption>
            </Tooltip>
          ) : (
            <ThicknessOption
              role="button"
              aria-label={`${opt} px`}
              aria-pressed={thickness === opt}
              $diameter={getDotDiameter(opt)}
              $isSelected={thickness === opt}
              $color={color || "grey"}
              onClick={() => {
                if (!disabled) onThicknessChange(opt);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !disabled) {
                  onThicknessChange(opt);
                }
              }}
              tabIndex={disabled ? -1 : 0}
            />
          )}
        </ThicknessCell>
      ))}
      <ThicknessCell>
        <Tooltip content="Thicker">
          <Button
            type="ghost"
            icon="Plus"
            aria-label="Thicker"
            size="small"
            disabled={disabled || thicker === undefined}
            onClick={() => thicker !== undefined && onThicknessChange(thicker)}
          />
        </Tooltip>
      </ThicknessCell>
    </ThicknessSliderWrapper>
  );
};
