/**
 * Work Orders configuration section – instance space, view, paths, fields.
 */

import { Input } from "@/components/ui";
import { SettingsRow } from "../../components";
import type { ConfigData } from "../../types";

interface WorkOrdersSectionProps {
	config: ConfigData;
	updateConfig: (key: keyof ConfigData, value: unknown) => void;
}

export function WorkOrdersSection({
	config,
	updateConfig,
}: WorkOrdersSectionProps) {
	return (
		<div className="space-y-0">
			<SettingsRow
				label="Work order instance space"
				description="The space in your data model where work order instances are stored."
			>
				<Input
					id="wo-instance-space"
					className="w-full"
					value={config.work_order_instance_space ?? ""}
					onChange={(e) =>
						updateConfig("work_order_instance_space", e.target.value)
					}
					aria-label="Work order instance space identifier"
				/>
			</SettingsRow>
			<SettingsRow
				label="Work order view"
				description="The view external ID used to read work order data (e.g. WorkOrder, CogniteMaintenanceOrder)."
			>
				<Input
					id="wo-view-external-id"
					className="w-full"
					value={config.work_order_view_external_id ?? ""}
					onChange={(e) =>
						updateConfig("work_order_view_external_id", e.target.value)
					}
					aria-label="Work order view external ID"
				/>
			</SettingsRow>
			<SettingsRow
				label="Path to asset class"
				description="Dot-separated path to the asset class property on a work order, used to match failure modes (e.g. mainAsset.assetClass.name)."
			>
				<Input
					id="wo-path-asset-class"
					className="w-full"
					value={config.path_to_asset_class_work_orders ?? ""}
					onChange={(e) =>
						updateConfig("path_to_asset_class_work_orders", e.target.value)
					}
					aria-label="Path to asset class on work orders"
				/>
			</SettingsRow>
			<SettingsRow
				label="Text fields"
				description="Comma-separated field names whose values are combined to form the work order text sent for classification (e.g. name, description)."
			>
				<Input
					id="wo-text-fields"
					className="w-full"
					value={(config.work_order_text_fields ?? []).join(", ")}
					onChange={(e) =>
						updateConfig(
							"work_order_text_fields",
							e.target.value
								.split(",")
								.map((s) => s.trim())
								.filter(Boolean)
						)
					}
					placeholder="name, description"
					aria-label="Comma-separated work order text field names"
				/>
			</SettingsRow>
			<SettingsRow
				label="Classification write-back field"
				description="The field name where the classification result (failure mode) is written back to the work order after classification."
			>
				<Input
					id="wo-classification-field"
					className="w-full"
					value={config.work_order_classification_field ?? ""}
					onChange={(e) =>
						updateConfig("work_order_classification_field", e.target.value)
					}
					aria-label="Field to write classification result to"
				/>
			</SettingsRow>
			<SettingsRow
				label="Lookup fields"
				description="Comma-separated fields searched when looking up a work order by ID."
			>
				<Input
					id="wo-lookup-fields"
					className="w-full"
					value={(config.work_order_lookup_fields ?? []).join(", ")}
					onChange={(e) =>
						updateConfig(
							"work_order_lookup_fields",
							e.target.value
								.split(",")
								.map((s) => s.trim())
								.filter(Boolean)
						)
					}
					aria-label="Comma-separated work order lookup field names"
				/>
			</SettingsRow>
		</div>
	);
}
