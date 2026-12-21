import type { DomainVocabulary } from "@/Blueprint/agent/customerVocabulary";
import { getAppConfig } from "@/app-config";
import {
  EMPTY_DOMAIN_VOCABULARY,
  loadReportTemplate,
  parseVocabularyMarkdown,
} from "./loadCustomerFiles";

export type LoadedCustomerConfig = Readonly<{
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
