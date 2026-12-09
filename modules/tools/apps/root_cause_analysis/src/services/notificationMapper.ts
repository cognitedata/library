import { resolveAppConfig } from "@/app-config/load";
import type { CdfListNode } from "@/services/cdfInstanceQuery";
import { readViewNodeProperties } from "@/services/cdfInstanceQuery";
import { getInstanceKindView } from "@/services/cdfViews";
import {
	buildNotificationProblemDescriptionLines,
	readNotificationIntakeDate,
} from "@/services/intakeProblemDescription";
import type { StartingPointNotification } from "@/types/startingPoint";
import {
	parseInstanceDirectRef,
	pickDisplayName,
	readTrimmedString,
} from "@/utils/cdfDirectRef";

function readAssetRef(
	rawProps: Record<string, unknown>,
	assetRelations: readonly { property: string }[]
): { space: string; externalId: string } | undefined {
	for (const relation of assetRelations) {
		const ref = parseInstanceDirectRef(rawProps[relation.property]);
		if (ref) return ref;
	}
	return undefined;
}

export function mapNodeToStartingPointNotification(
	node: CdfListNode
): StartingPointNotification {
	const rawProps = readViewNodeProperties(
		node,
		getInstanceKindView("notification")
	);
	const mapping = resolveAppConfig().viewMappings.notification;
	const descriptionProp = mapping?.descriptionProperty;
	const description = descriptionProp
		? (readTrimmedString(rawProps[descriptionProp]) ?? "")
		: "";
	const nameProps = mapping?.nameProperties ?? [];
	const title =
		pickDisplayName(rawProps, nameProps) ?? (description || node.externalId);
	const dueDate = readNotificationIntakeDate(rawProps);
	const problemDescriptionLines =
		buildNotificationProblemDescriptionLines(rawProps);
	const assetRef = readAssetRef(rawProps, mapping?.assetRelations ?? []);

	return {
		space: node.space,
		externalId: node.externalId,
		title,
		description: description || title,
		...(dueDate ? { dueDate } : {}),
		...(problemDescriptionLines.length > 0 ? { problemDescriptionLines } : {}),
		...(assetRef ? { assetRef } : {}),
	};
}
