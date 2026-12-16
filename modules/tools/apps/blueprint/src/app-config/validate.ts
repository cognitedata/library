import { AppConfigError } from "./errors";
import {
  type AccessControlSection,
  type AgentSection,
  type AppConfig,
  type AppSection,
  type CustomerSection,
  DATA_MODEL_VIEW_KEYS,
  type DataModelRef,
  type DataModelSection,
  type DataModelViewKey,
  type FieldsSection,
  type FusionSection,
  type LimitsSection,
  type ReportRiskSectionConfig,
  type ViewTriplet,
} from "./types";

const SUPPORTED_SCHEMA_VERSION = 1;

interface LimitBound {
  readonly min: number;
  readonly max: number;
}

const LIMIT_BOUNDS: Readonly<Record<keyof LimitsSection, LimitBound>> = {
  agentQueryDefaultLimit: { min: 1, max: 1000 },
  agentQueryMaxLimit: { min: 1, max: 10000 },
  canvasAssetInBatch: { min: 1, max: 10000 },
  resourceRetrieveChunk: { min: 1, max: 1000 },
  preambleMaxChars: { min: 100, max: 500000 },
  tsWindowPageSize: { min: 1, max: 100000 },
  tsWindowMaxRequests: { min: 1, max: 500 },
  shapesListMax: { min: 1, max: 100000 },
  reportsPageSize: { min: 1, max: 1000 },
  canvasUpdateBatchSize: { min: 1, max: 1000 },
  upsertBatchSize: { min: 1, max: 1000 },
  searchResultLimit: { min: 1, max: 1000 },
  unlinkedSearchLimit: { min: 1, max: 1000 },
  unlinkedSearchConcurrency: { min: 1, max: 50 },
  recentFilesLimit: { min: 1, max: 1000 },
  maxBackgroundFiles: { min: 1, max: 100 },
  queryStaleTimeMs: { min: 0, max: 86_400_000 },
  tsLatestRefreshMs: { min: 1000, max: 86_400_000 },
  tsLatestBatchMax: { min: 1, max: 1000 },
  relationContainsAnyMax: { min: 1, max: 100 },
  eagerRelationPrefetchMaxAssets: { min: 1, max: 1000 },
  sheetCopyConcurrency: { min: 1, max: 20 },
  sheetCopyMaxRetries: { min: 1, max: 200 },
  fileUrlCacheTtlMs: { min: 1000, max: 86_400_000 },
  fileDataCacheMaxBytes: { min: 1024, max: 4_294_967_296 },
  dmsLeafConcurrency: { min: 1, max: 50 },
  dmsRetryMax: { min: 1, max: 20 },
  dmsRetryBaseMs: { min: 10, max: 60_000 },
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function readNonEmptyString(
  obj: Record<string, unknown>,
  key: string,
  path: string,
  issues: string[]
): string {
  const val = obj[key];
  if (typeof val !== "string" || val.trim().length === 0) {
    issues.push(`${path}.${key}: must be a non-empty string`);
    return "";
  }
  return val;
}

function readString(
  obj: Record<string, unknown>,
  key: string,
  path: string,
  issues: string[]
): string {
  const val = obj[key];
  if (typeof val !== "string") {
    issues.push(`${path}.${key}: must be a string`);
    return "";
  }
  return val;
}

function readStringArray(
  obj: Record<string, unknown>,
  key: string,
  path: string,
  issues: string[]
): string[] {
  const val = obj[key];
  if (!Array.isArray(val) || !val.every((item) => typeof item === "string")) {
    issues.push(`${path}.${key}: must be an array of strings`);
    return [];
  }
  return val;
}

function readViewTriplet(value: unknown, path: string, issues: string[]): ViewTriplet {
  if (!isRecord(value)) {
    issues.push(`${path}: must be an object`);
    return { space: "", externalId: "" };
  }
  const space = readNonEmptyString(value, "space", path, issues);
  const externalId = readNonEmptyString(value, "externalId", path, issues);
  const versionRaw = value.version;
  if (
    versionRaw !== undefined &&
    (typeof versionRaw !== "string" || versionRaw.trim().length === 0)
  ) {
    issues.push(`${path}.version: must be a non-empty string when provided`);
  }
  return versionRaw !== undefined && typeof versionRaw === "string"
    ? { space, externalId, version: versionRaw }
    : { space, externalId };
}

function readDataModelRef(value: unknown, path: string, issues: string[]): DataModelRef {
  if (!isRecord(value)) {
    issues.push(`${path}: must be an object`);
    return { space: "", externalId: "", version: "" };
  }
  return {
    space: readNonEmptyString(value, "space", path, issues),
    externalId: readNonEmptyString(value, "externalId", path, issues),
    version: readNonEmptyString(value, "version", path, issues),
  };
}

function parseApp(raw: unknown, issues: string[]): AppSection {
  if (!isRecord(raw)) {
    issues.push("app: section is required and must be an object");
    return { name: "", externalId: "", description: "" };
  }
  return {
    name: readNonEmptyString(raw, "name", "app", issues),
    externalId: readNonEmptyString(raw, "externalId", "app", issues),
    description: readString(raw, "description", "app", issues),
  };
}

function parseDataModel(raw: unknown, issues: string[]): DataModelSection {
  const emptyViews = Object.fromEntries(
    DATA_MODEL_VIEW_KEYS.map((k) => [k, { space: "", externalId: "" }])
  ) as Record<DataModelViewKey, ViewTriplet>;

  if (!isRecord(raw)) {
    issues.push("dataModel: section is required and must be an object");
    return { views: emptyViews, enterpriseDataModel: { space: "", externalId: "", version: "" } };
  }

  const viewsRaw = raw.views;
  if (!isRecord(viewsRaw)) {
    issues.push("dataModel.views: must be an object");
  } else {
    for (const key of DATA_MODEL_VIEW_KEYS) {
      emptyViews[key] = readViewTriplet(viewsRaw[key], `dataModel.views.${key}`, issues);
    }
  }

  const enterpriseDataModel = readDataModelRef(
    raw.enterpriseDataModel,
    "dataModel.enterpriseDataModel",
    issues
  );
  return { views: emptyViews, enterpriseDataModel };
}

function parseAgent(raw: unknown, issues: string[]): AgentSection {
  if (!isRecord(raw)) {
    issues.push("agent: section is required and must be an object");
    return {
      externalId: "",
      name: "",
      description: "",
      model: "",
      runtimeVersion: "",
      queryTool: {
        name: "",
        description: "",
        extraViewExternalIds: [],
        additionalInstanceSpaces: [],
      },
    };
  }
  const qtRaw = raw.queryTool;
  let queryTool = {
    name: "",
    description: "",
    extraViewExternalIds: [] as string[],
    additionalInstanceSpaces: [] as string[],
  };
  if (!isRecord(qtRaw)) {
    issues.push("agent.queryTool: must be an object");
  } else {
    queryTool = {
      name: readNonEmptyString(qtRaw, "name", "agent.queryTool", issues),
      description: readString(qtRaw, "description", "agent.queryTool", issues),
      extraViewExternalIds: readStringArray(
        qtRaw,
        "extraViewExternalIds",
        "agent.queryTool",
        issues
      ),
      additionalInstanceSpaces: readStringArray(
        qtRaw,
        "additionalInstanceSpaces",
        "agent.queryTool",
        issues
      ),
    };
  }
  return {
    externalId: readString(raw, "externalId", "agent", issues),
    name: readNonEmptyString(raw, "name", "agent", issues),
    description: readString(raw, "description", "agent", issues),
    model: readNonEmptyString(raw, "model", "agent", issues),
    runtimeVersion: readNonEmptyString(raw, "runtimeVersion", "agent", issues),
    queryTool,
  };
}

function parseAccessControl(raw: unknown, issues: string[]): AccessControlSection {
  if (!isRecord(raw)) {
    issues.push("accessControl: section is required and must be an object");
    return { superuserGroupIds: [], editorGroupIds: [] };
  }
  return {
    superuserGroupIds: readStringArray(raw, "superuserGroupIds", "accessControl", issues),
    editorGroupIds: readStringArray(raw, "editorGroupIds", "accessControl", issues),
  };
}

function parseFields(raw: unknown, issues: string[]): FieldsSection {
  if (!isRecord(raw)) {
    issues.push("fields: section is required and must be an object");
    return { fileInspectorFields: [], assetCardFields: [], timeSeriesCardFields: [] };
  }
  return {
    fileInspectorFields: readStringArray(raw, "fileInspectorFields", "fields", issues),
    assetCardFields: readStringArray(raw, "assetCardFields", "fields", issues),
    timeSeriesCardFields: readStringArray(raw, "timeSeriesCardFields", "fields", issues),
  };
}

function parseReportRiskSections(raw: unknown, issues: string[]): ReportRiskSectionConfig[] {
  if (!Array.isArray(raw)) {
    issues.push("customer.reportRiskSections: must be an array");
    return [];
  }
  const result: ReportRiskSectionConfig[] = [];
  raw.forEach((entry, index) => {
    const path = `customer.reportRiskSections[${index}]`;
    if (!isRecord(entry)) {
      issues.push(`${path}: must be an object`);
      return;
    }
    result.push({
      id: readNonEmptyString(entry, "id", path, issues),
      sectionLabel: readNonEmptyString(entry, "sectionLabel", path, issues),
      ruleGroupNames: readStringArray(entry, "ruleGroupNames", path, issues),
    });
  });
  return result;
}

function parseCustomer(raw: unknown, issues: string[]): CustomerSection {
  if (!isRecord(raw)) {
    issues.push("customer: section is required and must be an object");
    return {
      vocabulary: "",
      reportTemplate: "",
      reportRiskSections: [],
      hiddenTimeSeriesPrefixes: [],
      rulesImportSheetNames: [],
    };
  }
  return {
    vocabulary: readString(raw, "vocabulary", "customer", issues),
    reportTemplate: readString(raw, "reportTemplate", "customer", issues),
    reportRiskSections: parseReportRiskSections(raw.reportRiskSections, issues),
    hiddenTimeSeriesPrefixes: readStringArray(raw, "hiddenTimeSeriesPrefixes", "customer", issues),
    rulesImportSheetNames: readStringArray(raw, "rulesImportSheetNames", "customer", issues),
  };
}

function parseLimits(raw: unknown, issues: string[]): LimitsSection {
  const result: Record<string, number> = {};
  const keys = Object.keys(LIMIT_BOUNDS) as Array<keyof LimitsSection>;
  if (!isRecord(raw)) {
    issues.push("limits: section is required and must be an object");
    for (const key of keys) {
      result[key] = LIMIT_BOUNDS[key].min;
    }
    return result as unknown as LimitsSection;
  }
  for (const key of keys) {
    const bound = LIMIT_BOUNDS[key];
    const val = raw[key];
    if (typeof val !== "number" || !Number.isInteger(val) || val < bound.min || val > bound.max) {
      issues.push(`limits.${key}: must be an integer between ${bound.min} and ${bound.max}`);
      result[key] = bound.min;
    } else {
      result[key] = val;
    }
  }
  return result as unknown as LimitsSection;
}

function parseFusion(raw: unknown, issues: string[]): FusionSection {
  if (!isRecord(raw)) {
    issues.push("fusion: section is required and must be an object");
    return { hostSuffix: "", defaultBaseUrl: "", fallbackOrganization: "" };
  }
  return {
    hostSuffix: readNonEmptyString(raw, "hostSuffix", "fusion", issues),
    defaultBaseUrl: readNonEmptyString(raw, "defaultBaseUrl", "fusion", issues),
    fallbackOrganization: readString(raw, "fallbackOrganization", "fusion", issues),
  };
}

export function parseConfigNode(raw: unknown): AppConfig {
  if (!isRecord(raw)) {
    throw new AppConfigError(["Config node properties must be an object"]);
  }
  const issues: string[] = [];

  if (raw.schemaVersion !== SUPPORTED_SCHEMA_VERSION) {
    issues.push(
      `schemaVersion: unsupported version ${String(raw.schemaVersion)} (expected ${SUPPORTED_SCHEMA_VERSION})`
    );
  }

  const app = parseApp(raw.app, issues);
  const dataModel = parseDataModel(raw.dataModel, issues);
  const agent = parseAgent(raw.agent, issues);
  const accessControl = parseAccessControl(raw.accessControl, issues);
  const fields = parseFields(raw.fields, issues);
  const customer = parseCustomer(raw.customer, issues);
  const limits = parseLimits(raw.limits, issues);
  const fusion = parseFusion(raw.fusion, issues);

  if (issues.length > 0) {
    throw new AppConfigError(issues);
  }

  return {
    schemaVersion: 1,
    name: typeof raw.name === "string" ? raw.name : undefined,
    description: typeof raw.description === "string" ? raw.description : undefined,
    app,
    dataModel,
    agent,
    accessControl,
    fields,
    customer,
    limits,
    fusion,
  };
}
