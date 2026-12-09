import { AssetPropertyList } from "@/components/equipment/AssetPropertyList";
import { LoadingRow } from "@/components/ui/LoadingRow";
import { useInstanceDetails } from "@/hooks/useInstanceDetails";
import {
	getInstancePreviewConfigForKind,
	getRelatedAssetView,
	type InstancePreviewViewKind,
} from "@/services/cdfViews";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { RelatedAssetRef } from "@/types/evidence";

export type InstanceEvidencePreviewProps =
	| {
			instance: InstanceRef;
			kind: InstancePreviewViewKind;
	  }
	| {
			instance: RelatedAssetRef;
			kind: "related";
	  };

export function InstanceEvidencePreview(props: InstanceEvidencePreviewProps) {
	const isRelated = props.kind === "related";
	const previewConfig = isRelated
		? undefined
		: getInstancePreviewConfigForKind(props.kind);
	const relatedView = isRelated
		? getRelatedAssetView(props.instance.type)
		: undefined;
	const entityLabel = isRelated
		? (relatedView?.entityLabel ?? "Asset")
		: (previewConfig?.description ?? "Instance");

	const { data, isLoading, error } = useInstanceDetails(
		props.instance,
		props.kind
	);

	if (isLoading) {
		return (
			<LoadingRow
				message={`Loading ${entityLabel.toLowerCase()} details…`}
				className="gap-2 py-8"
			/>
		);
	}

	if (error || !data) {
		return (
			<p className="py-4 text-sm text-muted-foreground">
				{error?.message ?? `${entityLabel} details unavailable.`}
			</p>
		);
	}

	return (
		<AssetPropertyList
			asset={data}
			instanceType={isRelated ? props.instance.type : undefined}
			displayProperties={previewConfig?.priorityProperties}
			showHeading={false}
			bordered={false}
		/>
	);
}
