import type { BlueprintReport } from "./compat-evaluate";

const sum = (counts: Record<string, number>): number =>
  Object.values(counts).reduce((a, b) => a + b, 0);

const lines = (title: string, counts: Record<string, number>): string[] =>
  Object.keys(counts).length === 0
    ? []
    : [`- ${title}:`, ...Object.entries(counts).map(([k, v]) => `  - ${v} × \`${k}\``)];

/** The readable report: counts and categories only. */
export function renderReportMarkdown(
  version: string,
  baselineVersion: string | undefined,
  reports: readonly BlueprintReport[],
  skipped: ReadonlyArray<{ externalId: string; outcome: string }>
): string {
  const out: string[] = [
    `# Compatibility report: ${version} against exported blueprints`,
    "",
    "Counts and categories only. Categories: **identical** (payload carries what is stored),",
    "**equivalent** (representation only), **repair** (intended 1.2.0 repair), **pre-existing**",
    `(${baselineVersion ?? "1.1.0"} writes the same), **unverified** (no ${baselineVersion ?? "1.1.0"} dump to compare with),`,
    "**unexpected** (a real difference).",
    "",
    "## Save payload against stored data",
    "",
    "| Blueprint | Items | Identical | Equivalent | Repairs | Pre-existing | Unverified | Unexpected | Checks failed |",
    "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
  ];
  for (const r of reports) {
    const c = r.payload.byCategory;
    out.push(
      `| \`${r.externalId}\` | ${r.payload.items} | ${c.identical} | ${c.equivalent} | ${c.repair} | ${c.preexisting} | ${c.unverified} | ${c.unexpected} | ${r.checks.filter((x) => !x.ok).length} |`
    );
  }
  out.push("", "## Loaded shapes against exported shapes", "");
  out.push(
    "| Blueprint | Shapes | Equivalent | Repairs | Pre-existing | Unverified | Unexpected |",
    "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"
  );
  for (const r of reports) {
    const c = r.shapes.byCategory;
    out.push(
      `| \`${r.externalId}\` | ${r.counts.shapes} | ${c.equivalent} | ${c.repair} | ${c.preexisting} | ${c.unverified} | ${c.unexpected} |`
    );
  }
  for (const s of skipped) out.push("", `- \`${s.externalId}\`: ${s.outcome}`);

  for (const r of reports) {
    out.push("", `## \`${r.externalId}\``, "");
    out.push(
      `- ${r.counts.shapes} shapes (${r.counts.sheets} sheets), ${r.counts.ruleGroups} rule groups (${r.counts.rules} rules), ${r.counts.shapeRuleGroupAssignments} assignments (${r.counts.assignmentsGainedByReconcile} gained by the load-time reconcile)`,
      `- load ${r.load.ms} ms, ${r.load.writes} writes, ${r.load.userNodeUpserts} user node upserts answered`,
      `- an unchanged save would write ${r.dirtySave.items} item(s) and delete ${r.dirtySave.deletes}`
    );
    out.push(
      ...lines("repairs in the payload", r.payload.repairs),
      ...lines("equivalent in the payload", r.payload.equivalent),
      ...lines("pre-existing in the payload", r.payload.preexisting),
      ...lines("unverified in the payload", r.payload.unverified),
      ...lines("UNEXPECTED in the payload", r.payload.unexpected),
      ...lines("repairs in the shapes", r.shapes.repairs),
      ...lines("equivalent in the shapes", r.shapes.equivalent),
      ...lines("pre-existing in the shapes", r.shapes.preexisting),
      ...lines("UNEXPECTED in the shapes", r.shapes.unexpected)
    );
    if (r.versionDiff) {
      const v = r.versionDiff;
      out.push(
        `- ${v.version} against ${version}: ${sum(v.repairs)} repairs, ${sum(v.unexpected)} unexpected; dirty items only in ${version}: ${v.dirtyKeysOnlyIn120}, only in ${v.version}: ${v.dirtyKeysOnly110}`,
        ...lines("differences classified as repair", v.repairs),
        ...lines("differences classified as unexpected", v.unexpected),
        ...lines(`shape changes only in ${version}`, v.shapeChangesOnlyIn120),
        ...lines(`shape changes only in ${v.version}`, v.shapeChangesOnly110)
      );
    }
    const failed = r.checks.filter((c) => !c.ok);
    out.push(
      `- checks: ${r.checks.length - failed.length}/${r.checks.length} pass`,
      ...failed.map((c) => `  - FAILED: ${c.name} ${JSON.stringify(c.detail ?? {})}`)
    );
  }
  return `${out.join("\n")}\n`;
}
