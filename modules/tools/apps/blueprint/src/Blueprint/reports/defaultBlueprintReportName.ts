/**
 * Ensures the markdown document title matches the saved report name.
 * Generated reports use `# Blueprint Report: {blueprint name}` but the user
 * may choose a different name when saving.
 */
export function syncBlueprintReportTitleInMarkdown(markdown: string, reportName: string): string {
  const trimmedName = reportName.trim();
  if (!trimmedName) return markdown;

  const titleLine = `# Blueprint Report: ${trimmedName}`;
  const lines = markdown.split("\n");
  let replaced = false;

  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i].trim();
    if (!trimmed.startsWith("#")) continue;
    lines[i] = titleLine;
    replaced = true;
    break;
  }

  if (!replaced) {
    return `${titleLine}\n\n${markdown}`;
  }
  return lines.join("\n");
}

/**
 * Default display name for a blueprint report from markdown heading lines.
 */
export function defaultBlueprintReportName(markdown: string): string {
  const lines = markdown.split("\n");
  for (const raw of lines) {
    const line = raw.trim();
    if (!line.startsWith("#")) continue;
    const stripped = line.replace(/^#+\s*/, "").trim();
    if (!stripped) continue;
    const lower = stripped.toLowerCase();
    if (lower.startsWith("blueprint report:")) {
      const rest = stripped.slice("Blueprint Report:".length).trim();
      return rest || "Blueprint report";
    }
    return stripped.length > 120 ? `${stripped.slice(0, 117)}…` : stripped;
  }
  return "Blueprint report";
}
