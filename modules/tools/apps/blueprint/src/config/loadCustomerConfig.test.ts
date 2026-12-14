import { DEFAULT_CUSTOMER_CONFIG } from "./customerConfig.types";
import {
  getCustomerVocabulary,
  getLoadedCustomerConfig,
  loadCustomerConfigForTest,
  loadCustomerReportGenerationPrompt,
} from "./loadCustomerConfig";

describe("loadCustomerConfig", () => {
  it("getLoadedCustomerConfig returns stable bundled config shape", () => {
    const loaded = getLoadedCustomerConfig();

    expect(loaded.config.vocabularyFile).toBeTruthy();
    expect(loaded.config.reportTemplateFile).toBeTruthy();
    expect(loaded.vocabulary).toBeDefined();
    expect(typeof loaded.reportTemplate).toBe("string");
    expect(getLoadedCustomerConfig()).toBe(loaded);
  });

  it("getCustomerVocabulary matches loaded vocabulary", () => {
    expect(getCustomerVocabulary()).toBe(getLoadedCustomerConfig().vocabulary);
  });

  it("loadCustomerReportGenerationPrompt matches loaded template", () => {
    expect(loadCustomerReportGenerationPrompt()).toBe(getLoadedCustomerConfig().reportTemplate);
  });

  it("loadCustomerConfigForTest uses empty vocabulary when file missing", () => {
    const loaded = loadCustomerConfigForTest(DEFAULT_CUSTOMER_CONFIG, {});
    expect(loaded.vocabulary).toEqual({ abbreviations: [], rankingHints: [], unitMap: [] });
    expect(loaded.reportTemplate).toBe("");
  });

  it("loadCustomerConfigForTest keeps empty abbreviations section and missing rankings", () => {
    const loaded = loadCustomerConfigForTest(DEFAULT_CUSTOMER_CONFIG, {
      [DEFAULT_CUSTOMER_CONFIG.vocabularyFile]: "## Abbreviations\n",
      [DEFAULT_CUSTOMER_CONFIG.reportTemplateFile]: "# Report\n",
    });

    expect(loaded.vocabulary.abbreviations).toEqual([]);
    expect(loaded.vocabulary.rankingHints).toEqual([]);
    expect(loaded.reportTemplate).toContain("Report");
  });
});
