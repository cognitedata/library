/**
 * Typed shape of the Blueprint CDF config node (`blueprint_config`).
 */

export interface ViewTriplet {
  readonly space: string;
  readonly externalId: string;
  readonly version?: string;
}

export interface DataModelRef {
  readonly space: string;
  readonly externalId: string;
  readonly version: string;
}

export interface AppSection {
  readonly name: string;
  readonly externalId: string;
  readonly description: string;
}

export const DATA_MODEL_VIEW_KEYS = [
  "asset",
  "timeSeries",
  "file",
  "equipment",
  "describable",
  "cdfUser",
  "creatable",
  "ruleSet",
  "rule",
  "ruleOutput",
  "resourceAttribute",
  "assignedRuleTarget",
] as const;

export type DataModelViewKey = (typeof DATA_MODEL_VIEW_KEYS)[number];

export interface DataModelSection {
  readonly views: Readonly<Record<DataModelViewKey, ViewTriplet>>;
  readonly enterpriseDataModel: DataModelRef;
}

export interface AgentQueryToolSection {
  readonly name: string;
  readonly description: string;
  readonly extraViewExternalIds: readonly string[];
  readonly additionalInstanceSpaces: readonly string[];
}

export interface AgentSection {
  readonly externalId: string;
  readonly name: string;
  readonly description: string;
  readonly model: string;
  readonly runtimeVersion: string;
  readonly queryTool: AgentQueryToolSection;
}

export interface AccessControlSection {
  readonly superuserGroupIds: readonly string[];
  readonly editorGroupIds: readonly string[];
}

export interface FieldsSection {
  readonly fileInspectorFields: readonly string[];
  readonly assetCardFields: readonly string[];
  readonly timeSeriesCardFields: readonly string[];
}

export interface ReportRiskSectionConfig {
  readonly id: string;
  readonly sectionLabel: string;
  readonly ruleGroupNames: readonly string[];
}

export interface CustomerSection {
  readonly vocabulary: string;
  readonly reportTemplate: string;
  readonly reportRiskSections: readonly ReportRiskSectionConfig[];
  readonly hiddenTimeSeriesPrefixes: readonly string[];
  readonly rulesImportSheetNames: readonly string[];
}

export interface LimitsSection {
  readonly agentQueryDefaultLimit: number;
  readonly agentQueryMaxLimit: number;
  readonly canvasAssetInBatch: number;
  readonly resourceRetrieveChunk: number;
  readonly preambleMaxChars: number;
  readonly tsWindowPageSize: number;
  readonly tsWindowMaxRequests: number;
  readonly shapesListMax: number;
  readonly reportsPageSize: number;
  readonly canvasUpdateBatchSize: number;
  readonly upsertBatchSize: number;
  readonly searchResultLimit: number;
  readonly unlinkedSearchLimit: number;
  readonly unlinkedSearchConcurrency: number;
  readonly recentFilesLimit: number;
  readonly maxBackgroundFiles: number;
  readonly queryStaleTimeMs: number;
  readonly tsLatestRefreshMs: number;
  readonly tsLatestBatchMax: number;
  readonly relationContainsAnyMax: number;
  readonly eagerRelationPrefetchMaxAssets: number;
  readonly sheetCopyConcurrency: number;
  readonly sheetCopyMaxRetries: number;
  readonly fileUrlCacheTtlMs: number;
  readonly fileDataCacheMaxBytes: number;
  readonly dmsLeafConcurrency: number;
  readonly dmsRetryMax: number;
  readonly dmsRetryBaseMs: number;
}

export interface FusionSection {
  readonly hostSuffix: string;
  readonly defaultBaseUrl: string;
  readonly fallbackOrganization: string;
}

export interface AppConfig {
  readonly schemaVersion: 1;
  readonly name?: string;
  readonly description?: string;
  readonly app: AppSection;
  readonly dataModel: DataModelSection;
  readonly agent: AgentSection;
  readonly accessControl: AccessControlSection;
  readonly fields: FieldsSection;
  readonly customer: CustomerSection;
  readonly limits: LimitsSection;
  readonly fusion: FusionSection;
}
