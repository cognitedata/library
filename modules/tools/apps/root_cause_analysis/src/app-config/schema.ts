/**
 * Zod schema for the RCAConfig node. Sections are strict (unknown keys are errors);
 * unknown top-level properties are ignored. Every issue is reported as
 * `RCAConfig.<path>: <message>`.
 */

import { z } from "zod";
import { AppConfigError } from "./errors";

export const SUPPORTED_SCHEMA_VERSION = 1;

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

const optionalViewsSchema = {
	incident: viewReferenceSchema.optional(),
	limsSamplePoint: viewReferenceSchema.optional(),
	limsResult: viewReferenceSchema.optional(),
};

const dataModelSchema = z.strictObject({
	views: z.strictObject({ ...requiredViewsSchema, ...optionalViewsSchema }),
});

const assetRelationSchema = z.strictObject({
	property: nonEmptyString,
	cardinality: z.enum(["single", "list"]),
	refSource: z.enum(["primaryAsset", "relatedEquipment"]),
});

const viewMappingSchema = z.strictObject({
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
	incident: viewMappingSchema.optional(),
	limsSamplePoint: viewMappingSchema.optional(),
	limsResult: viewMappingSchema.optional(),
});

const agentsSchema = z.strictObject({
	dataRetrievalExternalId: nonEmptyString,
	rcaAnalysisExternalId: nonEmptyString,
	resourceServerUri: nonEmptyString,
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
	hostSuffix: nonEmptyString,
	searchWorkspace: nonEmptyString,
	canvasWorkspace: nonEmptyString,
	/** Empty means no fallback. */
	fallbackOrganization: z.string().optional(),
});

const clusterSchema = z.strictObject({
	apiHostSuffix: nonEmptyString,
	hostAliases: z.record(z.string(), z.string()),
});

const positiveInt = z.number().int().min(1);
/** DMS request sizes and list limits. */
const dmsLimit = z.number().int().min(1).max(1000);

const limitsSchema = z.strictObject({
	catalogMaxTimeSeries: positiveInt,
	canvasMaxSupplementaryTimeSeries: positiveInt,
	canvasMaxFiles: positiveInt,
	catalogMaxWorkOrders: positiveInt,
	catalogMaxNotifications: positiveInt,
	catalogMaxIncidents: positiveInt,
	catalogMaxRelatedAssets: positiveInt,
	catalogMaxLimsSamplePoints: positiveInt,
	catalogMaxLimsResults: positiveInt,
	notificationSearchLimit: dmsLimit,
	assetPrefixSearchLimit: dmsLimit,
	intakeAssetResultLimit: dmsLimit,
	assetNotificationsMax: dmsLimit,
	instanceRetrieveBatchSize: dmsLimit,
	upsertBatchSize: dmsLimit,
	deleteBatchSize: dmsLimit,
	datapointsLimit: positiveInt,
	annotationQueryLimit: z.number().int().min(1).max(10_000),
	maxPromptReportChars: positiveInt,
});

/** Required and optional `{{token}}` placeholders per prompt template. */
export const PROMPT_PLACEHOLDERS = {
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
	askAtlasContextPrefix: { required: [], optional: [] },
	askAtlasContextSuffix: { required: [], optional: [] },
	askAtlasSeedMessage: { required: [], optional: [] },
} as const;

export type PromptKey = keyof typeof PROMPT_PLACEHOLDERS;

function promptTemplate(key: PromptKey) {
	const { required, optional } = PROMPT_PLACEHOLDERS[key];
	const allowed: readonly string[] = [...required, ...optional];
	return z.string().superRefine((template, context) => {
		const used = new Set(
			[...template.matchAll(/\{\{([^{}]*)\}\}/g)].map((match) => match[1] ?? "")
		);
		for (const token of required) {
			if (!used.has(token)) {
				context.addIssue({
					code: "custom",
					message: `missing required placeholder {{${token}}}`,
				});
			}
		}
		for (const token of used) {
			if (!allowed.includes(token)) {
				context.addIssue({
					code: "custom",
					message: `unknown placeholder {{${token}}}`,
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
	askAtlasContextPrefix: promptTemplate("askAtlasContextPrefix"),
	askAtlasContextSuffix: promptTemplate("askAtlasContextSuffix"),
	askAtlasSeedMessage: promptTemplate("askAtlasSeedMessage"),
});

export const configNodeSchema = z.object({
	schemaVersion: z
		.number()
		.int()
		.refine((version) => version === SUPPORTED_SCHEMA_VERSION, {
			message: `unsupported version (this app supports ${SUPPORTED_SCHEMA_VERSION})`,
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
