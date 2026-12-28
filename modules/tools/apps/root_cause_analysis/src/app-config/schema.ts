/**
 * Zod schema for the RCAConfig node. Sections are strict (unknown keys are errors);
 * unknown top-level properties are ignored. Every issue is reported as
 * `RCAConfig.<path>: <message>`.
 */

import { z } from "zod";
import { AppConfigError } from "./errors";

export const SUPPORTED_SCHEMA_VERSION = 1;
export const UNSUPPORTED_VERSION_MARKER = "unsupported version";

const nonEmptyString = z.string().min(1);
const stringList = z.array(z.string());

const viewReferenceSchema = z.strictObject({
	space: nonEmptyString,
	externalId: nonEmptyString,
	version: nonEmptyString,
});

const requiredViewsSchema = {
	asset: viewReferenceSchema,
	equipment: viewReferenceSchema,
	file: viewReferenceSchema,
	fileCategory: viewReferenceSchema,
	timeSeries: viewReferenceSchema,
	notification: viewReferenceSchema,
	workOrder: viewReferenceSchema,
	diagramAnnotation: viewReferenceSchema,
};

const dataModelSchema = z.strictObject({
	views: z.strictObject({ ...requiredViewsSchema }),
});

const assetRelationSchema = z.strictObject({
	property: nonEmptyString,
	cardinality: z.enum(["single", "list"]),
	refSource: z.enum(["primaryAsset", "relatedEquipment"]),
});

const viewMappingSchema = z.strictObject({
	nameProperties: stringList.optional(),
	descriptionProperty: nonEmptyString.optional(),
	sourceIdProperty: nonEmptyString.optional(),
	isoClassProperties: stringList.optional(),
	timelineDateProperties: stringList.optional(),
	categoryProperty: nonEmptyString.optional(),
	categoryCodeProperty: nonEmptyString.optional(),
	categoryNameProperties: stringList.optional(),
	canvasDisplayProperties: stringList.optional(),
	/** `null` shows all scalar properties. */
	previewDisplayProperties: stringList.nullable().optional(),
	instancePreview: z
		.strictObject({
			priorityProperties: stringList,
			titleProperty: nonEmptyString,
			statusProperty: nonEmptyString.optional(),
		})
		.optional(),
	assetRelations: z.array(assetRelationSchema).optional(),
	search: z
		.strictObject({
			searchProperties: stringList.optional(),
			displayNameProperties: stringList,
			descriptionProperty: nonEmptyString.optional(),
		})
		.optional(),
	intake: z.strictObject({ dateProperties: stringList }).optional(),
	intakeSelection: z
		.strictObject({
			displayLabelProperties: stringList,
			detailProperty: nonEmptyString.optional(),
		})
		.optional(),
});

const viewMappingsSchema = z.strictObject({
	asset: viewMappingSchema.optional(),
	equipment: viewMappingSchema.optional(),
	file: viewMappingSchema.optional(),
	fileCategory: viewMappingSchema.optional(),
	timeSeries: viewMappingSchema.optional(),
	notification: viewMappingSchema.optional(),
	workOrder: viewMappingSchema.optional(),
	diagramAnnotation: viewMappingSchema.optional(),
});

const positiveInt = z.number().int().min(1);
const nonNegativeInt = z.number().int().min(0);
/** DMS request sizes and list limits. */
const dmsLimit = z.number().int().min(1).max(1000);

const agentsSchema = z.strictObject({
	dataRetrievalExternalId: nonEmptyString,
	rcaAnalysisExternalId: nonEmptyString,
	resourceServerUri: z
		.string()
		.regex(/^[a-z][a-z0-9+.-]*$/, "must be a valid URI scheme"),
	agentsApiVersion: nonEmptyString,
	chatApiVersion: nonEmptyString,
	maxMessagesPerTurn: z.number().int().min(1).max(1000),
});

const canvasSchema = z.strictObject({
	schemaSpace: nonEmptyString,
	instanceSpace: nonEmptyString,
	canvasView: viewReferenceSchema,
	instanceView: viewReferenceSchema,
	annotationView: viewReferenceSchema,
});

const solutionTagSchema = z.strictObject({
	view: viewReferenceSchema,
	instanceSpace: nonEmptyString,
	externalId: nonEmptyString,
	name: nonEmptyString,
});

const fusionSchema = z.strictObject({
	hostSuffix: z.string().startsWith(".", "must start with '.'").min(2),
	searchWorkspace: nonEmptyString,
	canvasWorkspace: nonEmptyString,
	/** Empty means no fallback. */
	fallbackOrganization: z.string().optional(),
});

const clusterSchema = z.strictObject({
	apiHostSuffix: nonEmptyString,
});

const llmCallParamsSchema = z.strictObject({
	maxCompletionTokens: positiveInt,
	temperature: z.number().min(0).max(2),
});

const llmSchema = z.strictObject({
	model: nonEmptyString.optional(),
	canvasLayout: llmCallParamsSchema,
	timeSeriesSelection: llmCallParamsSchema,
	defaults: llmCallParamsSchema,
});

const validRegexString = nonEmptyString.superRefine((pattern, context) => {
	try {
		new RegExp(pattern, "i");
	} catch (error) {
		context.addIssue({
			code: "custom",
			message: `invalid regular expression: ${error instanceof Error ? error.message : String(error)}`,
		});
	}
});

const conventionsSchema = z.strictObject({
	relatedEntityIdPrefixes: stringList,
	incidentFileCategoryCodes: stringList,
	incidentFileCategoryNamePattern: validRegexString,
});

const limitsSchema = z.strictObject({
	canvasMaxSupplementaryTimeSeries: positiveInt,
	notificationSearchLimit: dmsLimit,
	intakeAssetResultLimit: dmsLimit,
	assetNotificationsMax: dmsLimit,
	instanceRetrieveBatchSize: dmsLimit,
	upsertBatchSize: dmsLimit,
	deleteBatchSize: dmsLimit,
	datapointsLimit: positiveInt,
	annotationQueryLimit: z.number().int().min(1).max(10_000),
	maxPromptReportChars: positiveInt,
	canvasListPageSize: dmsLimit,
	canvasListMaxPages: positiveInt,
	annotationMaxRecords: positiveInt,
	timeSeriesPreviewDays: positiveInt,
	searchDebounceMs: nonNegativeInt,
	searchMinQueryLength: positiveInt,
	searchStaleTimeMs: nonNegativeInt,
	agentResultStaleTimeMs: nonNegativeInt,
	detailsStaleTimeMs: nonNegativeInt,
	evidenceMaxFiles: positiveInt,
	evidenceMaxTimeSeries: positiveInt,
	evidenceMaxRelated: positiveInt,
});

/** Required and optional `<<token>>` placeholders per prompt template. */
const PROMPT_PLACEHOLDERS = {
	rcaAnalysis: {
		required: [
			"assetSpace",
			"assetExternalId",
			"equipmentClassInstruction",
			"sourceReferencing",
			"evidenceSections",
		],
		optional: [
			"assetNameLine",
			"startingNotificationBlock",
			"problemBlock",
			"profileBlock",
			"relatedAssetsSection",
		],
	},
	rcaAnalysisEquipmentClassSuggested: {
		required: ["classLabel", "classKey"],
		optional: [],
	},
	rcaAnalysisEquipmentClassUnknown: { required: [], optional: [] },
	rcaAnalysisSourceReferencing: {
		required: ["sourceRefLinkExamples"],
		optional: [],
	},
	evidenceRetrieval: {
		required: ["assetSpace", "assetExternalId", "bucketLines", "jsonKeys"],
		optional: ["problemDescriptionLine"],
	},
	canvasLayout: {
		required: ["jsonSchema", "rcaText", "catalogText"],
		optional: [],
	},
	timeSeriesSelection: {
		required: [
			"jsonSchema",
			"maxSelections",
			"rcaText",
			"candidateCount",
			"candidatesJson",
		],
		optional: [],
	},
	canvasLayoutJsonSchema: { required: [], optional: [] },
	timeSeriesSelectionJsonSchema: { required: [], optional: [] },
	jsonOnlySystem: { required: [], optional: [] },
	jsonRetry: { required: [], optional: [] },
	navigateCauseMapToolDescription: { required: [], optional: [] },
	askAtlasContextPrefix: { required: [], optional: [] },
	askAtlasContextSuffix: { required: [], optional: [] },
	askAtlasSeedMessage: { required: [], optional: [] },
} as const;

type PromptKey = keyof typeof PROMPT_PLACEHOLDERS;

function promptTemplate(key: PromptKey) {
	const { required, optional } = PROMPT_PLACEHOLDERS[key];
	const allowed: readonly string[] = [...required, ...optional];
	return z.string().superRefine((template, context) => {
		const used = new Set(
			[...template.matchAll(/<<([^<>]*)>>/g)].map((match) => match[1] ?? "")
		);
		for (const token of required) {
			if (!used.has(token)) {
				context.addIssue({
					code: "custom",
					message: `missing required placeholder <<${token}>>`,
				});
			}
		}
		for (const token of used) {
			if (!allowed.includes(token)) {
				context.addIssue({
					code: "custom",
					message: `unknown placeholder <<${token}>>`,
				});
			}
		}
	});
}

const promptsSchema = z.strictObject({
	rcaAnalysis: promptTemplate("rcaAnalysis"),
	rcaAnalysisEquipmentClassSuggested: promptTemplate(
		"rcaAnalysisEquipmentClassSuggested"
	),
	rcaAnalysisEquipmentClassUnknown: promptTemplate(
		"rcaAnalysisEquipmentClassUnknown"
	),
	rcaAnalysisSourceReferencing: promptTemplate("rcaAnalysisSourceReferencing"),
	evidenceRetrieval: promptTemplate("evidenceRetrieval"),
	canvasLayout: promptTemplate("canvasLayout"),
	timeSeriesSelection: promptTemplate("timeSeriesSelection"),
	canvasLayoutJsonSchema: promptTemplate("canvasLayoutJsonSchema"),
	timeSeriesSelectionJsonSchema: promptTemplate(
		"timeSeriesSelectionJsonSchema"
	),
	jsonOnlySystem: promptTemplate("jsonOnlySystem"),
	jsonRetry: promptTemplate("jsonRetry"),
	navigateCauseMapToolDescription: promptTemplate(
		"navigateCauseMapToolDescription"
	),
	askAtlasContextPrefix: promptTemplate("askAtlasContextPrefix"),
	askAtlasContextSuffix: promptTemplate("askAtlasContextSuffix"),
	askAtlasSeedMessage: promptTemplate("askAtlasSeedMessage"),
});

const configNodeSchema = z.object({
	schemaVersion: z
		.number()
		.int()
		.refine((version) => version === SUPPORTED_SCHEMA_VERSION, {
			message: `${UNSUPPORTED_VERSION_MARKER} (this app supports ${SUPPORTED_SCHEMA_VERSION})`,
		}),
	name: z.string().nullish(),
	description: z.string().nullish(),
	dataModel: dataModelSchema,
	viewMappings: viewMappingsSchema,
	agents: agentsSchema,
	canvas: canvasSchema,
	solutionTag: solutionTagSchema,
	fusion: fusionSchema,
	cluster: clusterSchema,
	llm: llmSchema,
	conventions: conventionsSchema,
	limits: limitsSchema,
	prompts: promptsSchema,
});

export type ConfigNode = z.infer<typeof configNodeSchema>;

/** Parses the node properties, throwing one {@link AppConfigError} that lists every issue. */
export function parseConfigNode(raw: unknown): ConfigNode {
	const result = configNodeSchema.safeParse(raw);
	if (result.success) return result.data;
	throw new AppConfigError(
		result.error.issues.map((issue) => {
			const path = issue.path.map(String).join(".");
			return `RCAConfig${path ? `.${path}` : ""}: ${issue.message}`;
		})
	);
}
