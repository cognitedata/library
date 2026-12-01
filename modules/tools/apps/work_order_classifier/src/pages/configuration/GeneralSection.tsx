/**
 * General configuration section – model space, model ID/version, config file actions.
 */

import { Input } from "@/components/ui";
import { SettingsRow } from "../../components";
import type { CdfSyncStatus } from "../../hooks/useConfigSync";
import type { ConfigData } from "../../types";
import { GeneralStorageActions } from "./GeneralStorageActions";

interface GeneralSectionProps {
	config: ConfigData;
	updateConfig: (key: keyof ConfigData, value: unknown) => void;
	cdfSyncStatus: CdfSyncStatus;
	cdfSyncMessage: string;
	onSyncToCdf: () => void;
	onLoadFromCdf: () => void;
	/** Requests reset — parent shows the confirmation dialog */
	onRequestReset: () => void;
	onImportFile: (e: React.ChangeEvent<HTMLInputElement>) => void;
	onExportConfig: () => void;
	fileInputRef: React.RefObject<HTMLInputElement | null>;
}

export function GeneralSection({
	config,
	updateConfig,
	cdfSyncStatus,
	cdfSyncMessage,
	onSyncToCdf,
	onLoadFromCdf,
	onRequestReset,
	onImportFile,
	onExportConfig,
	fileInputRef,
}: GeneralSectionProps) {
	return (
		<div className="space-y-0">
			<SettingsRow
				label="Model space"
				description="The Cognite Data Fusion space that contains your data model (e.g. work-order-classifier)."
			>
				<Input
					className="w-full"
					value={config.model_space ?? ""}
					onChange={(e) => updateConfig("model_space", e.target.value)}
					placeholder="e.g. work-order-classifier"
					id="config-model-space"
					aria-label="Data model space identifier"
				/>
			</SettingsRow>
			<SettingsRow
				label="Model ID"
				description="The unique identifier of the data model used for classification (e.g. WorkOrderClassifier)."
			>
				<Input
					className="w-full"
					value={config.model_external_id ?? ""}
					onChange={(e) => updateConfig("model_external_id", e.target.value)}
					placeholder="e.g. WorkOrderClassifier"
					id="config-model-external-id"
					aria-label="Data model identifier"
				/>
			</SettingsRow>
			<SettingsRow
				label="Model version"
				description="Version of the data model to use (e.g. v1). Contact your Cognite admin if unsure."
			>
				<Input
					className="w-full"
					value={config.model_version ?? ""}
					onChange={(e) => updateConfig("model_version", e.target.value)}
					placeholder="e.g. v1"
					id="config-model-version"
					aria-label="Model version"
				/>
			</SettingsRow>
			<SettingsRow
				label="Configuration storage"
				description="Changes are saved automatically in your browser. Use 'Save to Cognite' to share settings across users and devices, or 'Load from Cognite' to restore a shared configuration."
			>
				<GeneralStorageActions
					cdfSyncStatus={cdfSyncStatus}
					cdfSyncMessage={cdfSyncMessage}
					onSyncToCdf={onSyncToCdf}
					onLoadFromCdf={onLoadFromCdf}
					onRequestReset={onRequestReset}
					onImportFile={onImportFile}
					onExportConfig={onExportConfig}
					fileInputRef={fileInputRef}
				/>
			</SettingsRow>
		</div>
	);
}
