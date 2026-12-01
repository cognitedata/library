import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import type { Dispatch, RefObject, SetStateAction } from "react";
import type { CdfSyncStatus } from "../../hooks/useConfigSync";
import type { ConfigData } from "../../types";
import { AgentSection } from "./AgentSection";
import { AssetClassesSection } from "./AssetClassesSection";
import { FailureModesSection } from "./FailureModesSection";
import { GeneralSection } from "./GeneralSection";
import { WorkOrdersQuerySection } from "./WorkOrdersQuerySection";
import { WorkOrdersSection } from "./WorkOrdersSection";

export type ConfigSection =
	| "general"
	| "work-orders"
	| "work-orders-query"
	| "asset-classes"
	| "failure-modes"
	| "ai-agent";

interface ConfigActiveSectionProps {
	activeSection: ConfigSection;
	importError: string | null;
	config: ConfigData;
	setConfig: Dispatch<SetStateAction<ConfigData>>;
	updateConfig: (key: keyof ConfigData, value: unknown) => void;
	cdfSyncStatus: CdfSyncStatus;
	cdfSyncMessage: string;
	onSyncToCdf: () => void;
	onLoadFromCdf: () => void;
	onRequestReset: () => void;
	onImportFile: (e: React.ChangeEvent<HTMLInputElement>) => void;
	onExportConfig: () => void;
	fileInputRef: RefObject<HTMLInputElement | null>;
	editingAssetClass: string | null;
	setEditingAssetClass: (value: string | null) => void;
	editingFailureMode: string | null;
	setEditingFailureMode: (value: string | null) => void;
}

export function ConfigActiveSection({
	activeSection,
	importError,
	config,
	setConfig,
	updateConfig,
	cdfSyncStatus,
	cdfSyncMessage,
	onSyncToCdf,
	onLoadFromCdf,
	onRequestReset,
	onImportFile,
	onExportConfig,
	fileInputRef,
	editingAssetClass,
	setEditingAssetClass,
	editingFailureMode,
	setEditingFailureMode,
}: ConfigActiveSectionProps) {
	return (
		<>
			{importError && (
				<Alert variant="error" className="mb-4" aria-live="polite">
					<AlertTitle>Import failed</AlertTitle>
					<AlertDescription>{importError}</AlertDescription>
				</Alert>
			)}

			{activeSection === "general" && (
				<GeneralSection
					config={config}
					updateConfig={updateConfig}
					cdfSyncStatus={cdfSyncStatus}
					cdfSyncMessage={cdfSyncMessage}
					onSyncToCdf={onSyncToCdf}
					onLoadFromCdf={onLoadFromCdf}
					onRequestReset={onRequestReset}
					onImportFile={onImportFile}
					onExportConfig={onExportConfig}
					fileInputRef={fileInputRef}
				/>
			)}

			{activeSection === "work-orders" && (
				<WorkOrdersSection config={config} updateConfig={updateConfig} />
			)}

			{activeSection === "work-orders-query" && (
				<WorkOrdersQuerySection config={config} updateConfig={updateConfig} />
			)}

			{activeSection === "asset-classes" && (
				<AssetClassesSection
					config={config}
					setConfig={setConfig}
					editingAssetClass={editingAssetClass}
					setEditingAssetClass={setEditingAssetClass}
				/>
			)}

			{activeSection === "failure-modes" && (
				<FailureModesSection
					config={config}
					setConfig={setConfig}
					editingFailureMode={editingFailureMode}
					setEditingFailureMode={setEditingFailureMode}
				/>
			)}

			{activeSection === "ai-agent" && <AgentSection />}
		</>
	);
}
