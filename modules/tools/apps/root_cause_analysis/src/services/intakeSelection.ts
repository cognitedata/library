import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import {
	type CdfViewIntakeSelectionDisplay,
	getIntakeSelectionConfig,
	type IntakeSelectionFields,
	type IntakeSelectionFormatContext,
	type IntakeSelectionKind,
} from "@/services/cdfViews";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";
import { pickDisplayName, readTrimmedString } from "@/utils/cdfDirectRef";

/** Format context for full-width intake / edit chips (description + external id lines). */
export const FULL_WIDTH_INTAKE_CHIP_CONTEXT: IntakeSelectionFormatContext = {
	fullWidth: true,
};

/** Normalized display payload for intake selection chips. */
export interface IntakeSelectionDisplay {
	kind: IntakeSelectionKind;
	label: string;
	detail: string;
	subDetail?: string;
}

function resolveDetail(
	config: CdfViewIntakeSelectionDisplay,
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext
): string {
	const formatted = config.formatDetail?.(fields, context);
	if (formatted !== undefined) return formatted;

	if (config.detailProperty) {
		const propertyValue = readTrimmedString(fields[config.detailProperty]);
		if (propertyValue) return propertyValue;
	}

	return fields.externalId;
}

function resolveSubDetail(
	config: CdfViewIntakeSelectionDisplay,
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext
): string | undefined {
	return config.formatSubDetail?.(fields, context);
}

export function buildIntakeSelectionDisplay(
	kind: IntakeSelectionKind,
	fields: IntakeSelectionFields,
	context: IntakeSelectionFormatContext = {}
): IntakeSelectionDisplay {
	const config = getIntakeSelectionConfig(kind);

	return {
		kind,
		label:
			pickDisplayName(fields, config.displayLabelProperties) ??
			fields.externalId,
		detail: resolveDetail(config, fields, context),
		subDetail: resolveSubDetail(config, fields, context),
	};
}

function intakeSelectionFieldsFromNotification(
	notification: StartingPointNotification
): IntakeSelectionFields {
	return {
		externalId: notification.externalId,
		title: notification.title,
		name: notification.title,
		description: notification.description,
	};
}

function intakeSelectionFieldsFromAsset(
	asset: AssetSummary
): IntakeSelectionFields {
	return {
		externalId: asset.externalId,
		name: asset.name,
		description: asset.description,
		sourceId: asset.sourceId,
	};
}

function intakeSelectionFieldsFromSearchResult(
	result: IntakeEntrySearchResult
): IntakeSelectionFields {
	if (result.kind === "notification") {
		return intakeSelectionFieldsFromNotification(result.notification);
	}
	return intakeSelectionFieldsFromAsset(result.asset);
}

export function buildIntakeSelectionFromNotification(
	notification: StartingPointNotification,
	context?: IntakeSelectionFormatContext
): IntakeSelectionDisplay {
	return buildIntakeSelectionDisplay(
		"notification",
		intakeSelectionFieldsFromNotification(notification),
		context
	);
}

export function buildIntakeSelectionFromAsset(
	asset: AssetSummary,
	context?: IntakeSelectionFormatContext
): IntakeSelectionDisplay {
	return buildIntakeSelectionDisplay(
		"asset",
		intakeSelectionFieldsFromAsset(asset),
		context
	);
}

export function buildIntakeSelectionFromSearchResult(
	result: IntakeEntrySearchResult
): IntakeSelectionDisplay {
	return buildIntakeSelectionDisplay(
		result.kind,
		intakeSelectionFieldsFromSearchResult(result)
	);
}
