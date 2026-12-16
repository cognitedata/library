import type { RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { formatRuleLabel } from "@/Blueprint/utils/rule-expression-label";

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
      style={{
        display: "inline-block",
        width: 16,
        height: 16,
        borderRadius: 4,
        background: fill,
        border: `2px solid ${stroke ?? fill}`,
        flexShrink: 0,
        verticalAlign: "middle",
      }}
    />
  );
}

export function RuleRow({ rule, idx }: { rule: RuleGroup["rules"][number]; idx: number }) {
  const { fill, stroke } = resolveColor(rule.output);
  const expressionLabel = formatRuleLabel(rule.expression, rule.propertyBinding);
  return (
    <div style={{ display: "flex", alignItems: "center", gap: 10, fontSize: 12, minHeight: 24 }}>
      <span style={{ color: "#9ca3af", minWidth: 20, flexShrink: 0 }}>{idx + 1}.</span>
      <ColorSwatch fill={fill} stroke={stroke} />
      <span
        title={rule.expression}
        style={{
          flex: "1 1 auto",
          fontSize: 12,
          lineHeight: 1.45,
          color: "#6b7280",
          whiteSpace: "pre-wrap",
          wordBreak: "break-word",
          overflowWrap: "anywhere",
        }}
      >
        {expressionLabel}
      </span>
      {rule.output?.text && (
        <span style={{ fontSize: 11, color: "#6b7280", flexShrink: 0 }}>
          → "{rule.output.text}"
        </span>
      )}
    </div>
  );
}
