/**
 * Work Orders configuration section – instance space, view, paths, fields.
 */

import { useState } from "react";
import { Input } from "@/components/ui";
import { SettingsRow } from "../../components";
import type { ConfigData } from "../../types";
import {
	formatViewReferences,
	parseCommaSeparatedList,
	parseViewReferences,
} from "./viewReferences";

interface WorkOrdersSectionProps {
	config: ConfigData;
	updateConfig: (key: keyof ConfigData, value: unknown) => void;
}

interface CommitOnBlurInputProps {
	id: string;
	committed: string;
	onCommit: (draft: string) => void;
	placeholder?: string;
}

/**
 * Text input that buffers keystrokes locally (so typed commas/spaces survive)
 * and commits on blur or Enter. Shows the committed value when not editing.
 */
function CommitOnBlurInput({
	id,
	committed,
	onCommit,
	placeholder,
}: CommitOnBlurInputProps) {
	const [draft, setDraft] = useState<string | null>(null);

	const commit = () => {
		if (draft === null) return;
		onCommit(draft);
		setDraft(null);
	};

	return (
		<Input
			id={id}
			className="w-full"
			value={draft ?? committed}
			onChange={(e) => setDraft(e.target.value)}
			onBlur={commit}
			onKeyDown={(e) => {
				if (e.key === "Enter") commit();
			}}
			placeholder={placeholder}
		/>
	);
}

export function WorkOrdersSection({
	config,
	updateConfig,
}: WorkOrdersSectionProps) {
	return (
		<div className="space-y-0">
			<SettingsRow
				label="Work order instance space"
				htmlFor="wo-instance-space"
				description="The space in your data model where work order instances are stored."
			>
				<Input
					id="wo-instance-space"
					className="w-full"
					value={config.work_order_instance_space ?? ""}
					onChange={(e) =>
						updateConfig("work_order_instance_space", e.target.value)
					}
				/>
			</SettingsRow>
			<SettingsRow
				label="Work order view"
				htmlFor="wo-view-external-id"
				description="The view external ID used to read work order data (e.g. WorkOrder, CogniteMaintenanceOrder)."
			>
				<Input
					id="wo-view-external-id"
					className="w-full"
					value={config.work_order_view_external_id ?? ""}
					onChange={(e) =>
						updateConfig("work_order_view_external_id", e.target.value)
					}
				/>
			</SettingsRow>
			<SettingsRow
				label="Path to asset class"
				htmlFor="wo-path-asset-class"
				description="Comma- or dot-separated path to the asset class property on a work order, used to match failure modes (e.g. mainAsset.assetClass.name or assets,assetClass,name)."
			>
				<Input
					id="wo-path-asset-class"
					className="w-full"
					value={config.path_to_asset_class_work_orders ?? ""}
					onChange={(e) =>
						updateConfig("path_to_asset_class_work_orders", e.target.value)
					}
				/>
			</SettingsRow>
			<SettingsRow
				label="Related views"
				htmlFor="wo-related-views"
				description="Comma-separated views traversed by a multi-segment asset class path, as space:externalId/version (e.g. cdf_cdm:CogniteAsset/v1, cdf_cdm:CogniteAssetClass/v1). Invalid entries are ignored."
			>
				<CommitOnBlurInput
					id="wo-related-views"
					committed={formatViewReferences(
						config.path_to_asset_class_related_views
					)}
					onCommit={(draft) => {
						const views = parseViewReferences(draft);
						updateConfig(
							"path_to_asset_class_related_views",
							views.length > 0 ? views : null
						);
					}}
					placeholder="cdf_cdm:CogniteAsset/v1, cdf_cdm:CogniteAssetClass/v1"
				/>
			</SettingsRow>
			<SettingsRow
				label="Text fields"
				htmlFor="wo-text-fields"
				description="Comma-separated field names whose values are combined to form the work order text sent for classification (e.g. name, description)."
			>
				<CommitOnBlurInput
					id="wo-text-fields"
					committed={(config.work_order_text_fields ?? []).join(", ")}
					onCommit={(draft) =>
						updateConfig(
							"work_order_text_fields",
							parseCommaSeparatedList(draft)
						)
					}
					placeholder="name, description"
				/>
			</SettingsRow>
			<SettingsRow
				label="Classification write-back field"
				htmlFor="wo-classification-field"
				description="The field name where the classification result (failure mode) is written back to the work order after classification."
			>
				<Input
					id="wo-classification-field"
					className="w-full"
					value={config.work_order_classification_field ?? ""}
					onChange={(e) =>
						updateConfig("work_order_classification_field", e.target.value)
					}
				/>
			</SettingsRow>
			<SettingsRow
				label="Lookup fields"
				htmlFor="wo-lookup-fields"
				description="Comma-separated fields searched when looking up a work order by ID."
			>
				<CommitOnBlurInput
					id="wo-lookup-fields"
					committed={(config.work_order_lookup_fields ?? []).join(", ")}
					onCommit={(draft) =>
						updateConfig(
							"work_order_lookup_fields",
							parseCommaSeparatedList(draft)
						)
					}
				/>
			</SettingsRow>
		</div>
	);
}
