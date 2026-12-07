/**
 * CDF view definitions for canvas FDM cards and preview metadata.
 *
 * View references and data mappings come from the config node; labels, icons,
 * storage keys and chip formatters stay in code (`VIEW_UI`).
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig, ViewKey, ViewMapping } from "@/app-config/types";
import type { EntityBadgeVariant } from "@/services/sourceRefBadgeStyles";

/** Property keys to surface on industrial canvas FDM cards for a view. */
interface CdfViewCanvasDisplay {
	displayProperties: readonly string[];
}

/** Property keys used by asset intake search for a view. */
interface CdfViewSearchDisplay {
	/** Properties passed to instances.search (omit to search all indexed fields). */
	searchProperties?: readonly string[];
	/** View properties tried in order for the result display name. */
	displayNameProperties: readonly string[];
	/** View property used for the result description (defaults to empty string). */
	descriptionProperty?: string;
}

/** Configuration for a view participating in asset intake search. */
export interface AssetSearchViewConfig {
	readonly view: Pick<
		CdfViewDefinition,
		"type" | "space" | "externalId" | "version"
	>;
	readonly searchProperties?: readonly string[];
	readonly displayNameProperties: readonly string[];
	readonly descriptionProperty?: string;
}

/** Property keys to surface in asset/equipment preview panels. */
interface CdfViewPreviewDisplay {
	/**
	 * Whitelist of property keys to show. `null` shows all scalar properties and
	 * non-empty arrays of scalars (e.g. aliases). Other non-scalar values are excluded.
	 */
	displayProperties: readonly string[] | null;
}

/** Icon key for instance preview side panels. */
type PreviewIconKey = "notification" | "workOrder";

/** Property keys to show first in notification / work-order preview panels. */
interface CdfViewInstancePreviewDisplay {
	priorityProperties: readonly string[];
	description: string;
	icon: PreviewIconKey;
	titleProperty: string;
	statusProperty?: string;
	storageKey: string;
}

/** Preview config required by GenericInstancePreviewPanel. */
export type InstancePreviewConfig = CdfViewInstancePreviewDisplay;

/** Intake starting-point field mapping for notification-like views. */
export interface CdfViewIntakeDisplay {
	/** View properties tried in order for the problem-description date line. */
	dateProperties: readonly string[];
	/** Label for the date line in intake problem description copy. */
	dateLabel: string;
}

/** Registry key for intake search results and selection chips. */
export type IntakeSelectionKind = "notification" | "asset" | "incident";

/** Badge variant for intake selection chips. */
type IntakeSelectionBadgeVariant = EntityBadgeVariant;

/** Property bag used to build intake chip label/detail/subDetail lines. */
export type IntakeSelectionFields = Record<string, unknown> & {
	externalId: string;
};

export interface IntakeSelectionFormatContext {
	fullWidth?: boolean;
}

type FormatIntakeSelectionField = (
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext
) => string | undefined;

/** Display metadata for intake search sections and selection chips. */
export interface CdfViewIntakeSelectionDisplay {
	kind: IntakeSelectionKind;
	badgeVariant: IntakeSelectionBadgeVariant;
	/** Accessible label for the chip clear action. */
	clearLabel: string;
	/** Section heading in unified intake search results. */
	searchSectionLabel: string;
	/** Fields tried in order for the chip title line. */
	displayLabelProperties: readonly string[];
	/** Fallback detail field when {@link formatDetail} is omitted or returns undefined. */
	detailProperty?: string;
	/** Override the second chip line (defaults to {@link detailProperty} / externalId). */
	formatDetail?: FormatIntakeSelectionField;
	/** Optional third chip line (e.g. incident number + severity). */
	formatSubDetail?: FormatIntakeSelectionField;
}

function readTrimmedString(value: unknown): string | undefined {
	if (typeof value !== "string") return undefined;
	const trimmed = value.trim();
	return trimmed.length > 0 ? trimmed : undefined;
}

function formatAssetChipDetail(
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext
): string | undefined {
	const description = readTrimmedString(fields.description);
	const name = readTrimmedString(fields.name);
	if (context.fullWidth && description && description !== name) {
		return description;
	}
	return fields.externalId;
}

function formatAssetChipSubDetail(
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext
): string | undefined {
	const description = readTrimmedString(fields.description);
	const name = readTrimmedString(fields.name);
	if (context.fullWidth && description && description !== name) {
		return fields.externalId;
	}
	return undefined;
}

function formatIncidentSubDetail(
	fields: IntakeSelectionFields,
	_context: IntakeSelectionFormatContext
): string | undefined {
	const parts = [
		readTrimmedString(fields.num) ?? readTrimmedString(fields.incidentNumber),
		readTrimmedString(fields.severity),
	].filter((part): part is string => part !== undefined);
	return parts.length > 0 ? parts.join(" · ") : undefined;
}

export interface CdfViewDefinition {
	type: "view";
	space: string;
	externalId: string;
	version: string;
	/** Singular label for UI copy and error messages (e.g. "Asset", "Equipment"). */
	entityLabel?: string;
	canvas?: CdfViewCanvasDisplay;
	preview?: CdfViewPreviewDisplay;
	instancePreview?: CdfViewInstancePreviewDisplay;
	/** Direct-relation properties linking instances to assets (for timeline queries). */
	assetRelations?: readonly NotificationAssetRelation[];
	/** Asset intake search field mapping for this view. */
	search?: CdfViewSearchDisplay;
	/** Intake starting-point copy and property mapping. */
	intake?: CdfViewIntakeDisplay;
	/** Intake search section and selection chip display. */
	intakeSelection?: CdfViewIntakeSelectionDisplay;
	/**
	 * Logical key when this view is used for data-retrieval instance fetch/enrich
	 * ({@link resolveViewForInstanceKind}).
	 *
	 * Set on views included in `INSTANCE_RETRIEVAL_VIEWS`. Must match `instanceKind` on
	 * the corresponding `DATA_RETRIEVAL_REF_RESOURCE_DEFS` row when registry-driven.
	 * Each value must be unique across that list.
	 *
	 * @example 'file' | 'timeSeries' | 'workOrder' | 'notification'
	 */
	instanceKind?: string;
}

/** Views used for related-asset intake previews with required display metadata. */
export interface RelatedInstanceViewDefinition extends CdfViewDefinition {
	entityLabel: string;
	preview: CdfViewPreviewDisplay;
}

/** How an asset link is stored on a notification or work-order view. */
export interface NotificationAssetRelation {
	readonly property: string;
	readonly cardinality: "single" | "list";
	/** Which investigation refs to match against this property. */
	readonly refSource: "primaryAsset" | "relatedEquipment";
}

/** Views that the retrieval and preview features resolve by instance kind. */
export type InstanceKind = "file" | "timeSeries" | "workOrder" | "notification";

export type InstancePreviewViewKind = "notification" | "workOrder";

/** A view definition that is tagged with its instance kind. */
export type InstanceKindView = CdfViewDefinition & {
	instanceKind: InstanceKind;
};

type InstancePreviewUi = Pick<
	CdfViewInstancePreviewDisplay,
	"description" | "icon" | "storageKey"
>;

type IntakeSelectionUi = Omit<
	CdfViewIntakeSelectionDisplay,
	"displayLabelProperties" | "detailProperty"
> &
	Partial<
		Pick<
			CdfViewIntakeSelectionDisplay,
			"displayLabelProperties" | "detailProperty"
		>
	>;

/** Display metadata that stays in code; the config node supplies the data mappings. */
interface ViewUi {
	entityLabel?: string;
	instanceKind?: InstanceKind;
	instancePreview?: InstancePreviewUi;
	intakeDateLabel?: string;
	intakeSelection?: IntakeSelectionUi;
}

const VIEW_UI: Partial<Record<ViewKey, ViewUi>> = {
	notification: {
		instanceKind: "notification",
		instancePreview: {
			description: "Notification",
			icon: "notification",
			storageKey: "notificationPreviewPanelWidth",
		},
		intakeDateLabel: "Start time",
		intakeSelection: {
			kind: "notification",
			badgeVariant: "notification",
			clearLabel: "Clear selected notification",
			searchSectionLabel: "Notifications",
		},
	},
	asset: {
		entityLabel: "Asset",
		intakeSelection: {
			kind: "asset",
			badgeVariant: "asset",
			clearLabel: "Clear selected asset",
			searchSectionLabel: "Assets",
			formatDetail: formatAssetChipDetail,
			formatSubDetail: formatAssetChipSubDetail,
		},
	},
	// Equipment-like tags are CogniteAsset children in the shipped Cognite Core mapping.
	equipment: { entityLabel: "Equipment" },
	file: { instanceKind: "file" },
	timeSeries: { instanceKind: "timeSeries" },
	workOrder: {
		instanceKind: "workOrder",
		instancePreview: {
			description: "Work order",
			icon: "workOrder",
			storageKey: "workOrderPreviewPanelWidth",
		},
	},
	incident: {
		intakeSelection: {
			kind: "incident",
			badgeVariant: "incident",
			clearLabel: "Clear selected incident",
			searchSectionLabel: "Incidents",
			displayLabelProperties: ["name", "title", "description"],
			detailProperty: "externalId",
			formatSubDetail: formatIncidentSubDetail,
		},
	},
};

function buildInstancePreview(
	ui: ViewUi | undefined,
	mapping: ViewMapping | undefined
): CdfViewInstancePreviewDisplay | undefined {
	if (!ui?.instancePreview || !mapping?.instancePreview) return undefined;
	return {
		...ui.instancePreview,
		priorityProperties: mapping.instancePreview.priorityProperties,
		titleProperty: mapping.instancePreview.titleProperty,
		statusProperty: mapping.instancePreview.statusProperty,
	};
}

function buildIntake(
	ui: ViewUi | undefined,
	mapping: ViewMapping | undefined
): CdfViewIntakeDisplay | undefined {
	if (!ui?.intakeDateLabel || !mapping?.intake) return undefined;
	return {
		dateProperties: mapping.intake.dateProperties,
		dateLabel: ui.intakeDateLabel,
	};
}

function buildIntakeSelection(
	ui: ViewUi | undefined,
	mapping: ViewMapping | undefined
): CdfViewIntakeSelectionDisplay | undefined {
	const base = ui?.intakeSelection;
	if (!base) return undefined;
	const displayLabelProperties =
		mapping?.intakeSelection?.displayLabelProperties ??
		base.displayLabelProperties;
	if (!displayLabelProperties) return undefined;
	return {
		...base,
		displayLabelProperties,
		detailProperty:
			mapping?.intakeSelection?.detailProperty ?? base.detailProperty,
	};
}

/**
 * Definition of one view: the reference and data mappings from the config node
 * merged with the display metadata kept in code.
 *
 * @param key - View key.
 * @param config - Config to read; defaults to the installed config.
 * @returns The definition, or `undefined` when the node does not configure the view.
 */
function getViewDefinition(
	key: ViewKey,
	config?: AppConfig
): CdfViewDefinition | undefined {
	const resolved = resolveAppConfig(config);
	const ref = resolved.dataModel.views[key];
	if (!ref) return undefined;
	const mapping = resolved.viewMappings[key];
	const ui = VIEW_UI[key];
	return {
		type: "view",
		space: ref.space,
		externalId: ref.externalId,
		version: ref.version,
		entityLabel: ui?.entityLabel,
		instanceKind: ui?.instanceKind,
		canvas: mapping?.canvasDisplayProperties && {
			displayProperties: mapping.canvasDisplayProperties,
		},
		preview:
			mapping?.previewDisplayProperties !== undefined
				? { displayProperties: mapping.previewDisplayProperties }
				: ui?.entityLabel
					? { displayProperties: null }
					: undefined,
		instancePreview: buildInstancePreview(ui, mapping),
		assetRelations: mapping?.assetRelations,
		search: mapping?.search,
		intake: buildIntake(ui, mapping),
		intakeSelection: buildIntakeSelection(ui, mapping),
	} satisfies CdfViewDefinition;
}

function requireView(key: ViewKey, config?: AppConfig): CdfViewDefinition {
	const view = getViewDefinition(key, config);
	if (!view) {
		throw new Error(`View "${key}" is not configured in the RCA config node`);
	}
	return view;
}

function requireInstanceKindView(
	key: ViewKey,
	kind: InstanceKind,
	config?: AppConfig
): InstanceKindView {
	return { ...requireView(key, config), instanceKind: kind };
}

export function getNotificationView(config?: AppConfig): InstanceKindView {
	return requireInstanceKindView("notification", "notification", config);
}

export function getFileView(config?: AppConfig): InstanceKindView {
	return requireInstanceKindView("file", "file", config);
}

export function getTimeSeriesView(config?: AppConfig): InstanceKindView {
	return requireInstanceKindView("timeSeries", "timeSeries", config);
}

export function getWorkOrderView(config?: AppConfig): InstanceKindView {
	return requireInstanceKindView("workOrder", "workOrder", config);
}

/** File view without instance-kind or canvas metadata. */
export function getCogniteFileView(config?: AppConfig): CdfViewDefinition {
	return requireView("file", config);
}

export function getFileCategoryView(config?: AppConfig): CdfViewDefinition {
	return requireView("fileCategory", config);
}

export type RelatedAssetInstanceType = "asset" | "equipment";

function requireRelatedView(
	key: RelatedAssetInstanceType,
	config?: AppConfig
): RelatedInstanceViewDefinition {
	const view = requireView(key, config);
	const { entityLabel, preview } = view;
	if (!entityLabel || !preview) {
		throw new Error(`View "${key}" is missing preview configuration`);
	}
	return { ...view, entityLabel, preview };
}

export function getAssetView(
	config?: AppConfig
): RelatedInstanceViewDefinition {
	return requireRelatedView("asset", config);
}

export function getEquipmentView(
	config?: AppConfig
): RelatedInstanceViewDefinition {
	return requireRelatedView("equipment", config);
}

/**
 * Equipment-like tags are CogniteAsset children in the shipped Cognite Core mapping.
 * The equipment role keeps its UI label while resolving through the asset view.
 */
export function getEquipmentTagView(
	config?: AppConfig
): RelatedInstanceViewDefinition {
	return getEquipmentView(config);
}

export function getRelatedAssetViews(
	config?: AppConfig
): Record<RelatedAssetInstanceType, RelatedInstanceViewDefinition> {
	return {
		asset: getAssetView(config),
		equipment: getEquipmentView(config),
	};
}

export function getRelatedAssetView(
	type: RelatedAssetInstanceType,
	config?: AppConfig
): RelatedInstanceViewDefinition {
	return requireRelatedView(type, config);
}

/** Incident view, or `undefined` when the node does not configure it. */
export function getIncidentView(
	config?: AppConfig
): CdfViewDefinition | undefined {
	return getViewDefinition("incident", config);
}

/** LIMS sample point view, or `undefined` when the node does not configure it. */
export function getLimsSamplePointView(
	config?: AppConfig
): CdfViewDefinition | undefined {
	return getViewDefinition("limsSamplePoint", config);
}

/** LIMS result view, or `undefined` when the node does not configure it. */
export function getLimsResultView(
	config?: AppConfig
): CdfViewDefinition | undefined {
	return getViewDefinition("limsResult", config);
}

const INSTANCE_RETRIEVAL_KEYS = [
	"file",
	"timeSeries",
	"workOrder",
	"notification",
] as const satisfies readonly ViewKey[];

export function resolveViewForInstanceKind(
	kind: InstanceKind,
	config?: AppConfig
): InstanceKindView {
	const key = INSTANCE_RETRIEVAL_KEYS.find((candidate) => candidate === kind);
	if (!key) {
		throw new Error(`No CDF view configured for instance kind: ${kind}`);
	}
	return requireInstanceKindView(key, kind, config);
}

const CANVAS_VIEW_KEYS = [
	"notification",
	"asset",
	"equipment",
	"file",
	"timeSeries",
	"workOrder",
	"incident",
	"limsSamplePoint",
	"limsResult",
] as const satisfies readonly ViewKey[];

const PREVIEW_VIEW_KEYS = [
	"asset",
	"equipment",
] as const satisfies readonly ViewKey[];

const INSTANCE_PREVIEW_VIEW_KEYS = [
	"notification",
	"workOrder",
] as const satisfies readonly ViewKey[];

function findViewByReference(
	keys: readonly ViewKey[],
	viewSpace: string,
	viewExternalId: string,
	viewVersion: string,
	config?: AppConfig
): CdfViewDefinition | undefined {
	for (const key of keys) {
		const view = getViewDefinition(key, config);
		if (
			view?.space === viewSpace &&
			view.externalId === viewExternalId &&
			view.version === viewVersion
		) {
			return view;
		}
	}
	return undefined;
}

export function getCanvasDisplayProperties(
	viewSpace: string,
	viewExternalId: string,
	viewVersion: string,
	config?: AppConfig
): readonly string[] | undefined {
	return findViewByReference(
		CANVAS_VIEW_KEYS,
		viewSpace,
		viewExternalId,
		viewVersion,
		config
	)?.canvas?.displayProperties;
}

export function getPreviewDisplayProperties(
	viewSpace: string,
	viewExternalId: string,
	viewVersion: string,
	config?: AppConfig
): readonly string[] | null | undefined {
	return findViewByReference(
		PREVIEW_VIEW_KEYS,
		viewSpace,
		viewExternalId,
		viewVersion,
		config
	)?.preview?.displayProperties;
}

export function getPreviewDisplayPropertiesForView(
	view: Pick<CdfViewDefinition, "space" | "externalId" | "version">,
	config?: AppConfig
): readonly string[] | null | undefined {
	return getPreviewDisplayProperties(
		view.space,
		view.externalId,
		view.version,
		config
	);
}

export function getPreviewConfig(
	view: Pick<CdfViewDefinition, "instancePreview">
): InstancePreviewConfig {
	const preview = view.instancePreview;
	if (
		!preview?.description ||
		!preview.icon ||
		!preview.titleProperty ||
		!preview.storageKey
	) {
		throw new Error("View is missing instance preview configuration");
	}
	return preview;
}

export function getInstancePreviewConfigForView(
	viewSpace: string,
	viewExternalId: string,
	viewVersion: string,
	config?: AppConfig
): InstancePreviewConfig | undefined {
	const match = findViewByReference(
		INSTANCE_PREVIEW_VIEW_KEYS,
		viewSpace,
		viewExternalId,
		viewVersion,
		config
	);
	return match?.instancePreview ? getPreviewConfig(match) : undefined;
}

/** CDF view used to retrieve notification / work-order preview details. */
export function getInstancePreviewViewForKind(
	kind: InstancePreviewViewKind,
	config?: AppConfig
): InstanceKindView {
	return resolveViewForInstanceKind(kind, config);
}

/** Instance preview metadata for notification / work-order evidence tabs. */
export function getInstancePreviewConfigForKind(
	kind: InstancePreviewViewKind,
	config?: AppConfig
): InstancePreviewConfig {
	return getPreviewConfig(getInstancePreviewViewForKind(kind, config));
}

export function getNotificationIntakeDisplay(
	config?: AppConfig
): CdfViewIntakeDisplay {
	const intake = getNotificationView(config).intake;
	if (!intake) {
		throw new Error("The notification view is missing intake configuration");
	}
	return intake;
}

const INTAKE_SELECTION_KEYS = [
	"notification",
	"asset",
	"incident",
] as const satisfies readonly ViewKey[];

/** Intake selection kinds in unified search section order, for configured views only. */
export function getIntakeSelectionKinds(
	config?: AppConfig
): readonly IntakeSelectionKind[] {
	return INTAKE_SELECTION_KEYS.flatMap((key) => {
		const kind = getViewDefinition(key, config)?.intakeSelection?.kind;
		return kind ? [kind] : [];
	});
}

/** Chip and section display for an intake kind. Needs no configured view, only display metadata. */
export function getIntakeSelectionConfig(
	kind: IntakeSelectionKind,
	config?: AppConfig
): CdfViewIntakeSelectionDisplay {
	const { viewMappings } = resolveAppConfig(config);
	for (const key of INTAKE_SELECTION_KEYS) {
		const selection = buildIntakeSelection(VIEW_UI[key], viewMappings[key]);
		if (selection?.kind === kind) return selection;
	}
	throw new Error(`No intake selection config for kind: ${kind}`);
}

/** Views queried during asset intake search (AND first, OR fallback). */
export function getAssetSearchViews(
	config?: AppConfig
): readonly AssetSearchViewConfig[] {
	const asset = getAssetView(config);
	const { search } = asset;
	if (!search) return [];
	return [
		{
			view: {
				type: asset.type,
				space: asset.space,
				externalId: asset.externalId,
				version: asset.version,
			},
			searchProperties: search.searchProperties,
			displayNameProperties: search.displayNameProperties,
			descriptionProperty: search.descriptionProperty,
		},
	];
}
