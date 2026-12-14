/**
 * Agent Response Formatter
 *
 * Utilities for cleaning and formatting agent responses before displaying to users.
 * Removes technical metadata and non-user-facing information.
 */

/**
 * Removes technical metadata blocks from agent response text.
 *
 * Strips patterns like:
 * - "Space: not returned by tool, External ID: site_a:asset:..."
 * - Lists of equipment with external IDs that are not relevant to user-facing output
 *
 * @param text - The raw agent response text
 * @returns Cleaned text with metadata blocks removed
 */
export function cleanAgentResponse(text: string): string {
  if (!text) return text;

  let cleaned = text;

  // Pattern 1: Remove lines that start with equipment/shape IDs followed by Space/External ID metadata
  // Format: "D-801A — Space: not returned by tool, External ID: site_a:asset:5377425187183119"
  // Also handles variations like "PT-1045 · High Pressure Alert" with metadata following
  cleaned = cleaned.replace(
    /^[A-Z]+-\d+[A-Z]?\s*[·—]\s*(?:Space:.*?External ID:.*?)?(?:\n|$)/gm,
    ""
  );

  // Pattern 2: Remove standalone lines that are just "Space: not returned by tool, External ID: ..."
  cleaned = cleaned.replace(/^Space:\s*not returned by tool,\s*External ID:.*?$/gm, "");

  // Pattern 3: Remove trailing metadata blocks that appear at the end of the message
  // Look for a pattern where multiple lines of shape + external ID data appears
  cleaned = cleaned.replace(/\n\nExamples with Space.*?(?=\n\n|$)/is, "");

  // Pattern 4: Clean up any leftover blank lines
  cleaned = cleaned.replace(/\n{3,}/g, "\n\n");

  return cleaned.trim();
}
