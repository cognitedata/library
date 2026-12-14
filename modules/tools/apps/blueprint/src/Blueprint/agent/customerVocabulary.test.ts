import { describe, expect, it } from "vitest";

import {
  type DomainVocabulary,
  buildTerminologyPreambleLines,
  buildVocabToolHint,
} from "./customerVocabulary";

const emptyVocab: DomainVocabulary = {
  abbreviations: [],
  rankingHints: [],
  unitMap: [],
};

describe("customerVocabulary", () => {
  it("returns empty terminology block when abbreviations are absent", () => {
    expect(buildTerminologyPreambleLines(emptyVocab)).toEqual([]);
  });

  it("renders abbreviation lines in the terminology block", () => {
    expect(
      buildTerminologyPreambleLines({
        ...emptyVocab,
        abbreviations: [{ term: "WO", definition: "Work order" }],
      })
    ).toEqual(["", "Terminology:", "- WO = Work order"]);
  });

  it("returns empty tool hint when rankings and units are absent", () => {
    expect(buildVocabToolHint(emptyVocab)).toBe("");
  });

  it("renders ranking hints and unit map in the tool hint", () => {
    const hint = buildVocabToolHint({
      abbreviations: [],
      rankingHints: [{ property: "risk", ranking: "higher = worse" }],
      unitMap: [{ property: "pressure", unit: "psi" }],
    });

    expect(hint).toContain("RANKINGS");
    expect(hint).toContain("risk: higher = worse");
    expect(hint).toContain("pressure → psi");
  });
});
