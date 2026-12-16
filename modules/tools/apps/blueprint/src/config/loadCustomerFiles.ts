import type { DomainVocabulary } from "@/Blueprint/agent/customerVocabulary";
import { createLogger } from "@/utils/logger";

const log = createLogger("loadCustomerFiles");

export const EMPTY_DOMAIN_VOCABULARY: DomainVocabulary = {
  abbreviations: [],
  rankingHints: [],
  unitMap: [],
};

/** Strip HTML comments from markdown customer files. */
export function stripHtmlComments(markdown: string): string {
  return markdown.replace(/<!--[\s\S]*?-->/g, "").trim();
}

function parseBulletLine(line: string): { term: string; definition: string } | null {
  const trimmed = line.trim();
  if (!trimmed.startsWith("-")) return null;
  const body = trimmed.slice(1).trim();
  if (!body) return null;

  const dashSep = body.match(/^(.+?)\s+[—–-]\s+(.+)$/);
  if (dashSep) {
    return { term: dashSep[1]!.trim(), definition: dashSep[2]!.trim() };
  }

  const arrowSep = body.match(/^(.+?)\s+→\s+(.+)$/);
  if (arrowSep) {
    return { term: arrowSep[1]!.trim(), definition: arrowSep[2]!.trim() };
  }

  return null;
}

type SectionKey = "abbreviations" | "rankingHints" | "unitMap";

const SECTION_PATTERNS: Array<{ key: SectionKey; pattern: RegExp }> = [
  { key: "abbreviations", pattern: /^##\s+Abbreviations\b/i },
  { key: "rankingHints", pattern: /^##\s+Property rankings\b/i },
  { key: "unitMap", pattern: /^##\s+Units\b/i },
];

function sectionKeyForLine(line: string): SectionKey | null {
  for (const { key, pattern } of SECTION_PATTERNS) {
    if (pattern.test(line.trim())) return key;
  }
  return null;
}

function parseSectionLines(lines: string[], section: SectionKey): DomainVocabulary[SectionKey] {
  if (section === "abbreviations") {
    const out: DomainVocabulary["abbreviations"] = [];
    for (const line of lines) {
      const parsed = parseBulletLine(line);
      if (parsed) out.push({ term: parsed.term, definition: parsed.definition });
    }
    return out;
  }

  if (section === "rankingHints") {
    const out: DomainVocabulary["rankingHints"] = [];
    for (const line of lines) {
      const parsed = parseBulletLine(line);
      if (parsed) out.push({ property: parsed.term, ranking: parsed.definition });
    }
    return out;
  }

  const out: DomainVocabulary["unitMap"] = [];
  for (const line of lines) {
    const parsed = parseBulletLine(line);
    if (parsed) out.push({ property: parsed.term, unit: parsed.definition });
  }
  return out;
}

function vocabularyHasContent(vocab: DomainVocabulary): boolean {
  return (
    vocab.abbreviations.length > 0 || vocab.rankingHints.length > 0 || vocab.unitMap.length > 0
  );
}

function logVocabularyLoaded(vocab: DomainVocabulary): void {
  const parts: string[] = [];
  if (vocab.abbreviations.length) parts.push(`${vocab.abbreviations.length} abbreviations`);
  if (vocab.rankingHints.length) parts.push(`${vocab.rankingHints.length} rankings`);
  if (vocab.unitMap.length) parts.push(`${vocab.unitMap.length} units`);
  log.info(`Customer vocabulary loaded: ${parts.join(", ")}`);
}

/** Parse `customer/vocabulary.md` into agent vocabulary. */
export function parseVocabularyMarkdown(raw: string): DomainVocabulary {
  const withoutComments = stripHtmlComments(raw);
  if (!withoutComments.trim()) return { ...EMPTY_DOMAIN_VOCABULARY };

  const lines = withoutComments.split(/\r?\n/);
  const sections: Record<SectionKey, string[]> = {
    abbreviations: [],
    rankingHints: [],
    unitMap: [],
  };

  let current: SectionKey | null = null;

  for (const line of lines) {
    const section = sectionKeyForLine(line);
    if (section) {
      current = section;
      continue;
    }
    if (/^##\s+/.test(line.trim())) {
      log.warn(`Unknown vocabulary section header ignored: ${line.trim()}`);
      current = null;
      continue;
    }
    if (current) sections[current].push(line);
  }

  const vocab: DomainVocabulary = {
    abbreviations: parseSectionLines(
      sections.abbreviations,
      "abbreviations"
    ) as DomainVocabulary["abbreviations"],
    rankingHints: parseSectionLines(
      sections.rankingHints,
      "rankingHints"
    ) as DomainVocabulary["rankingHints"],
    unitMap: parseSectionLines(sections.unitMap, "unitMap") as DomainVocabulary["unitMap"],
  };

  if (vocabularyHasContent(vocab)) {
    logVocabularyLoaded(vocab);
  }

  return vocab;
}

/** Load report generation prompt from markdown (comments stripped). */
export function loadReportTemplate(raw: string): string {
  if (!raw.trim()) return "";
  return stripHtmlComments(raw);
}
