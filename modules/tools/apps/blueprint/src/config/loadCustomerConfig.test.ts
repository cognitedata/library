import {
  getCustomerVocabulary,
  getLoadedCustomerConfig,
  loadCustomerReportGenerationPrompt,
} from "./loadCustomerConfig";

describe("loadCustomerConfig", () => {
  it("getLoadedCustomerConfig returns stable bundled config shape", () => {
    const loaded = getLoadedCustomerConfig();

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
});
