import type { AppSettings } from "@/Blueprint/service/app-settings.service";
import { type AppConfig, installAppConfig, loadAppConfig } from "@/app-config";
import fixture from "./app-config.fixture.json";

export function createTestAppConfig(overrides?: Partial<AppConfig>): AppConfig {
  const base = loadAppConfig(structuredClone(fixture));
  if (!overrides) return base;
  return { ...base, ...overrides };
}

export function createTestAppSettings(overrides?: Partial<AppSettings>): AppSettings {
  const node = createTestAppConfig();
  return {
    Asset: { ...node.dataModel.views.asset },
    "Time Series": { ...node.dataModel.views.timeSeries },
    File: { ...node.dataModel.views.file },
    fileInspectorFields: [...node.fields.fileInspectorFields],
    assetCardFields: [...node.fields.assetCardFields],
    ...overrides,
  };
}

export function installTestAppConfig(overrides?: Partial<AppConfig>): AppConfig {
  return installAppConfig(createTestAppConfig(overrides));
}
