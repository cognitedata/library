import type { DomainVocabulary } from "@/Blueprint/agent/customerVocabulary";
import { getAppConfig } from "@/app-config";
import { type CustomerConfig, DEFAULT_CUSTOMER_CONFIG } from "./customerConfig.types";
import {
  EMPTY_DOMAIN_VOCABULARY,
  loadReportTemplate,
  parseVocabularyMarkdown,
} from "./loadCustomerFiles";

export type LoadedCustomerConfig = Readonly<{
  config: CustomerConfig;
  vocabulary: DomainVocabulary;
  reportTemplate: string;
}>;

const cache = new WeakMap<object, LoadedCustomerConfig>();

export function getLoadedCustomerConfig(): LoadedCustomerConfig {
  const node = getAppConfig();
  const cached = cache.get(node);
  if (cached) return cached;
  const { vocabulary, reportTemplate } = node.customer;
  const loaded: LoadedCustomerConfig = {
    config: DEFAULT_CUSTOMER_CONFIG,
    vocabulary: vocabulary ? parseVocabularyMarkdown(vocabulary) : { ...EMPTY_DOMAIN_VOCABULARY },
    reportTemplate: reportTemplate ? loadReportTemplate(reportTemplate) : "",
  };
  cache.set(node, loaded);
  return loaded;
}

export function getCustomerVocabulary(): DomainVocabulary {
  return getLoadedCustomerConfig().vocabulary;
}

export function loadCustomerReportGenerationPrompt(): string {
  return getLoadedCustomerConfig().reportTemplate;
}

/** Test helper — build config from explicit markdown strings. */
export function loadCustomerConfigForTest(
  paths: CustomerConfig,
  files: Record<string, string>
): LoadedCustomerConfig {
  const vocabularyRaw = files[paths.vocabularyFile] ?? "";
  const reportRaw = files[paths.reportTemplateFile] ?? "";
  return {
    config: paths,
    vocabulary: vocabularyRaw
      ? parseVocabularyMarkdown(vocabularyRaw)
      : { ...EMPTY_DOMAIN_VOCABULARY },
    reportTemplate: reportRaw ? loadReportTemplate(reportRaw) : "",
  };
}
