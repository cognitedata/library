import type { RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { formatRuleLabel } from "@/Blueprint/utils/rule-expression-label";
import type { ReactNode } from "react";
import { useState } from "react";

/** Returns a valid CSS colour or undefined for a given output object. */
export function resolveColor(output: RuleOutput | undefined): { fill?: string; stroke?: string } {
  if (!output) return {};
  return { fill: output.fill, stroke: output.stroke };
}

export function ColorSwatch({ fill, stroke }: { fill?: string; stroke?: string }) {
  if (!fill) return null;
  return (
    <span
      title={`Fill: ${fill}${stroke ? ` / Outline: ${stroke}` : ""}`}
      className="inline-block size-4 shrink-0 rounded border-2 border-solid align-middle"
      style={{ background: fill, borderColor: stroke ?? fill }}
    />
  );
}

export function RuleRow({ rule, idx }: { rule: RuleGroup["rules"][number]; idx: number }) {
  const { fill, stroke } = resolveColor(rule.output);
  const expressionLabel = formatRuleLabel(rule.expression, rule.propertyBinding);
  return (
    <div className="flex min-h-6 items-center gap-2.5 text-xs">
      <span className="min-w-5 shrink-0 text-gray-400">{idx + 1}.</span>
      <ColorSwatch fill={fill} stroke={stroke} />
      <span
        title={rule.expression}
        className="flex-1 break-words whitespace-pre-wrap text-xs leading-[1.45] text-gray-500 [overflow-wrap:anywhere]"
      >
        {expressionLabel}
      </span>
      {rule.output?.text && (
        <span className="shrink-0 text-[11px] text-gray-500">→ "{rule.output.text}"</span>
      )}
    </div>
  );
}

type ExpandableGroupRowProps = {
  name: string;
  rules: RuleGroup["rules"];
  /** Shown when known; null while loading. */
  ruleCount: number | null;
  loading?: boolean;
  isError?: boolean;
  selected?: boolean;
  compact?: boolean;
  leading?: ReactNode;
  actions?: ReactNode;
};

export function ExpandableGroupRow({
  name,
  rules,
  ruleCount,
  loading = false,
  isError = false,
  selected = false,
  compact = false,
  leading,
  actions,
}: ExpandableGroupRowProps) {
  const [expanded, setExpanded] = useState(false);
  const handleToggle = () => setExpanded((open) => !open);
  const maxSwatches = compact ? 6 : 8;

  return (
    <div
      className={`overflow-hidden border ${compact ? "rounded-md" : "rounded-lg"} ${
        selected ? "border-blue-300 bg-blue-50" : "border-gray-200 bg-white"
      }`}
    >
      <div
        className={`flex items-center gap-2 ${compact ? "bg-[#fafafa] px-3.5 py-2" : "px-4 py-3"}`}
      >
        {leading}
        <button
          type="button"
          onClick={handleToggle}
          title={expanded ? "Collapse" : "Expand conditions"}
          className={`flex shrink-0 cursor-pointer items-center justify-center rounded border-none bg-transparent p-0 text-gray-500 transition-transform duration-150 ${
            compact ? "h-4 w-4 text-[10px]" : "h-6 w-6"
          } ${expanded ? "rotate-90" : "rotate-0"}`}
        >
          ▶
        </button>

        <button
          type="button"
          className="min-w-0 flex-1 cursor-pointer border-none bg-transparent p-0 text-left [font:inherit]"
          onClick={handleToggle}
        >
          <span
            className={`line-clamp-2 break-words whitespace-normal font-semibold ${
              compact ? "text-[13px] text-gray-700" : "text-sm text-gray-900"
            }`}
            title={name}
          >
            {name}
          </span>
          {/* Fixed slots: the count and the swatches fill in without moving anything. */}
          <span
            className="ml-2 inline-flex min-w-16 align-middle"
            data-testid="group-count-slot"
            aria-busy={loading}
          >
            {ruleCount !== null && (
              <span className="rounded-full bg-gray-100 px-[7px] py-px text-[11px] text-gray-500">
                {ruleCount} {ruleCount === 1 ? "rule" : "rules"}
              </span>
            )}
          </span>
          <span
            className="ml-2 inline-flex min-w-36 items-center gap-[3px] align-middle"
            data-testid="group-swatch-slot"
          >
            {rules.slice(0, maxSwatches).map((r) => {
              const { fill, stroke } = resolveColor(r.output);
              return fill ? (
                <span
                  key={r.id}
                  title={r.expression}
                  data-testid="group-swatch"
                  className="inline-block size-3 shrink-0 rounded-[3px] border-2 border-solid"
                  style={{ background: fill, borderColor: stroke ?? fill }}
                />
              ) : null;
            })}
            {rules.length > maxSwatches && (
              <span className="text-[10px] text-gray-400">+{rules.length - maxSwatches}</span>
            )}
          </span>
        </button>

        {actions}
      </div>

      {expanded && (!compact || rules.length > 0) && (
        <div
          className={`border-t border-gray-100 bg-[#fafafa] ${
            compact ? "pt-1.5 pr-3.5 pb-2.5 pl-9" : "pt-2 pr-4 pb-3 pl-12"
          }`}
        >
          {loading ? (
            <p className="m-0 text-[13px] italic text-gray-400">Loading conditions…</p>
          ) : isError ? (
            <p className="m-0 text-[13px] italic text-gray-400">Couldn't load conditions.</p>
          ) : rules.length === 0 ? (
            <p className="m-0 text-[13px] italic text-gray-400">No conditions defined.</p>
          ) : (
            <div className={`flex flex-col ${compact ? "gap-[5px]" : "gap-1.5"}`}>
              {rules.map((rule, idx) => (
                <RuleRow key={rule.id} rule={rule} idx={idx} />
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
