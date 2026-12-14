import type { DomainVocabulary } from "@/Blueprint/agent/customerVocabulary";
import bundledAppJson from "../../app.json";
import { type CustomerConfig, DEFAULT_CUSTOMER_CONFIG } from "./customerConfig.types";
import {
  EMPTY_DOMAIN_VOCABULARY,
  loadReportTemplate,
  parseVocabularyMarkdown,
} from "./loadCustomerFiles";

/** Eager glob — keys resolved at build time; runtime lookup uses app.json paths. */
const customerMarkdownByPath = import.meta.glob("../../customer/**/*.md", {
  query: "?raw",
  import: "default",
  eager: true,
}) as Record<string, string>;

function normalizePathKey(path: string): string {
  return path.replace(/\\/g, "/").replace(/^\.\//, "");
}

function lookupCustomerMarkdown(relativePath: string): string {
  const target = normalizePathKey(relativePath);
  const entry = Object.entries(customerMarkdownByPath).find(([key]) =>
    normalizePathKey(key).endsWith(target)
  );
  return entry?.[1] ?? "";
}

export type LoadedCustomerConfig = Readonly<{
  config: CustomerConfig;
  vocabulary: DomainVocabulary;
  reportTemplate: string;
}>;

function resolveCustomerConfigPaths(): CustomerConfig {
  const fromApp = (bundledAppJson as { customerConfig?: Partial<CustomerConfig> }).customerConfig;
  return {
    vocabularyFile: fromApp?.vocabularyFile ?? DEFAULT_CUSTOMER_CONFIG.vocabularyFile,
    reportTemplateFile: fromApp?.reportTemplateFile ?? DEFAULT_CUSTOMER_CONFIG.reportTemplateFile,
  };
}

function buildLoadedCustomerConfig(paths: CustomerConfig): LoadedCustomerConfig {
  const vocabularyRaw = lookupCustomerMarkdown(paths.vocabularyFile);
  const reportRaw = lookupCustomerMarkdown(paths.reportTemplateFile);

  return {
    config: paths,
    vocabulary: vocabularyRaw
      ? parseVocabularyMarkdown(vocabularyRaw)
      : { ...EMPTY_DOMAIN_VOCABULARY },
    reportTemplate: reportRaw ? loadReportTemplate(reportRaw) : "",
  };
}

const loaded = buildLoadedCustomerConfig(resolveCustomerConfigPaths());

export function getLoadedCustomerConfig(): LoadedCustomerConfig {
  return loaded;
}

export function getCustomerVocabulary(): DomainVocabulary {
  return loaded.vocabulary;
}

export function loadCustomerReportGenerationPrompt(): string {
  return loaded.reportTemplate;
}

/** Test helper — build config from explicit paths without re-globbing. */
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
