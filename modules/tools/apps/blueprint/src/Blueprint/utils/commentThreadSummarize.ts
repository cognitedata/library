import type { BlueprintComment } from "@/Blueprint/typings";

const MAX_ROOTS = 20;
const ROOT_TEXT = 400;
const REPLY_TEXT = 200;
const MAX_REPLIES_PER_ROOT = 10;
const TOTAL_CAP = 6000;

function trunc(s: string, max: number): string {
  return s.length > max ? `${s.slice(0, max - 1)}…` : s;
}

/**
 * Flattens a comment thread for agent summarization, with strict size caps.
 */
export function flattenCommentThreadForSummarize(
  roots: BlueprintComment[],
  repliesByParent: Map<string, BlueprintComment[]>,
  resourceLabel: string | undefined
): string {
  const lines: string[] = [];
  if (resourceLabel?.trim()) {
    lines.push(`Resource: ${resourceLabel.trim()}`);
    lines.push("");
  }

  let omitted = 0;
  const rootsSlice = roots.slice(0, MAX_ROOTS);
  omitted += Math.max(0, roots.length - MAX_ROOTS);

  for (const root of rootsSlice) {
    lines.push(
      `[Root] ${root.authorEmail} @ ${root.createdAt}${root.resolved ? " (resolved)" : ""}`
    );
    lines.push(trunc(root.text, ROOT_TEXT));
    const allReplies = repliesByParent.get(root.externalId) ?? [];
    const replies = allReplies.slice(0, MAX_REPLIES_PER_ROOT);
    omitted += Math.max(0, allReplies.length - MAX_REPLIES_PER_ROOT);
    for (const r of replies) {
      lines.push(`  [Reply] ${r.authorEmail} @ ${r.createdAt}`);
      lines.push(`  ${trunc(r.text, REPLY_TEXT).split("\n").join("\n  ")}`);
    }
    lines.push("");
  }

  let body = lines.join("\n").trimEnd();
  if (body.length > TOTAL_CAP) {
    body = `${body.slice(0, TOTAL_CAP - 1)}…`;
  }
  if (omitted > 0) {
    body += `\n\n[Thread truncated — ${omitted} comment(s) omitted]`;
  }
  return body;
}

export const COMMENT_THREAD_SUMMARIZE_INSTRUCTION =
  "Summarize this blueprint comment thread in a conversational way. Focus on: (1) what the discussion was about (objective), (2) what was agreed or decided (outcome), and any open action items. Skip metadata and avoid repeating individual messages verbatim. Keep it natural and readable, like explaining the thread to a colleague.\n\n---\n\n";
