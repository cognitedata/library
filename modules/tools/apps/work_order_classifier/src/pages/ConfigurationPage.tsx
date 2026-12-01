/**
 * Configuration page – always-visible sidebar navigation with aligned section content.
 * CDF sync is delegated to useConfigSync; all other state is local UI concern.
 */

import {
	AlertTriangle,
	Bot,
	Code,
	FileText,
	Layers,
	Settings,
} from "lucide-react";
import { useCallback, useRef, useState } from "react";
import { getAppConfig } from "@/app-config/runtime";
import { useNavigation } from "@/contexts/NavigationContext";
import { DataCard } from "../components";
import { useConfig } from "../hooks/useConfig";
import { useConfigSync } from "../hooks/useConfigSync";
import { type ConfigData, configFromDict, configToDict } from "../types";
import {
	ConfigActiveSection,
	type ConfigSection,
} from "./configuration/ConfigActiveSection";
import { ConfigConfirmDialogs } from "./configuration/ConfigConfirmDialogs";
import { ConfigSectionNav } from "./configuration/ConfigSectionNav";
import { ConfigurationPageHeader } from "./configuration/ConfigurationPageHeader";

const IMPORT_ERROR_MESSAGE =
	"Invalid JSON or config format. Check the file and try again.";

const SIDEBAR_ITEMS: {
	id: ConfigSection;
	label: string;
	icon: typeof Settings;
}[] = [
	{ id: "general", label: "General", icon: Settings },
	{ id: "work-orders", label: "Work orders", icon: FileText },
	{ id: "work-orders-query", label: "Work orders query", icon: Code },
	{ id: "asset-classes", label: "Asset classes", icon: Layers },
	{ id: "failure-modes", label: "Failure modes", icon: AlertTriangle },
	{ id: "ai-agent", label: "AI Agent", icon: Bot },
];

export function ConfigurationPage() {
	const { config, setConfig } = useConfig();
	const { navigate } = useNavigation();
	const { cdfSyncStatus, cdfSyncMessage, syncToCdf, loadFromCdf, resetConfig } =
		useConfigSync();
	const [activeSection, setActiveSection] = useState<ConfigSection>("general");
	const [editingAssetClass, setEditingAssetClass] = useState<string | null>(
		null
	);
	const [editingFailureMode, setEditingFailureMode] = useState<string | null>(
		null
	);
	const [importError, setImportError] = useState<string | null>(null);
	const [showResetDialog, setShowResetDialog] = useState(false);
	const [showLoadDialog, setShowLoadDialog] = useState(false);
	const fileInputRef = useRef<HTMLInputElement>(null);

	const updateConfig = useCallback(
		(key: keyof ConfigData, value: unknown) => {
			setConfig((prev) => ({ ...prev, [key]: value }));
		},
		[setConfig]
	);

	const handleImportFile = useCallback(
		(e: React.ChangeEvent<HTMLInputElement>) => {
			const file = e.target.files?.[0];
			e.target.value = "";
			if (!file) return;
			setImportError(null);
			const reader = new FileReader();
			reader.onload = () => {
				try {
					const raw = reader.result as string;
					const data = JSON.parse(raw);
					if (data && typeof data === "object" && !Array.isArray(data)) {
						setConfig(configFromDict(data as Record<string, unknown>));
					} else {
						setImportError(IMPORT_ERROR_MESSAGE);
					}
				} catch (err) {
					setImportError(
						err instanceof Error ? err.message : IMPORT_ERROR_MESSAGE
					);
				}
			};
			reader.onerror = () => setImportError("Failed to read file.");
			reader.readAsText(file);
		},
		[setConfig]
	);

	const exportConfig = useCallback(() => {
		const dict = configToDict(config);
		dict.last_updated = new Date().toISOString();
		const blob = new Blob([JSON.stringify(dict, null, 2)], {
			type: "application/json",
		});
		const url = URL.createObjectURL(blob);
		const a = document.createElement("a");
		a.href = url;
		a.download = "work_order_config.json";
		a.click();
		URL.revokeObjectURL(url);
	}, [config]);

	const handleConfirmReset = useCallback(async () => {
		setShowResetDialog(false);
		await resetConfig(configFromDict(getAppConfig().sampleConfig));
	}, [resetConfig]);

	return (
		<div className="flex min-h-full w-full min-w-0 flex-1 flex-col gap-4">
			<ConfigurationPageHeader onBack={() => navigate("classifier")} />

			{/* Sidebar + content — sidebar always visible */}
			<div className="flex min-h-0 w-full min-w-0 flex-1 gap-4">
				{/* Left sidebar — always shown */}
				<ConfigSectionNav
					items={SIDEBAR_ITEMS}
					activeSection={activeSection}
					onSelect={setActiveSection}
				/>

				{/* Main content */}
				<main className="flex min-h-0 min-w-0 flex-1 flex-col">
					<DataCard
						className="min-h-0 flex-1"
						title={
							SIDEBAR_ITEMS.find((s) => s.id === activeSection)?.label ??
							"Configuration"
						}
					>
						<ConfigActiveSection
							activeSection={activeSection}
							importError={importError}
							config={config}
							setConfig={setConfig}
							updateConfig={updateConfig}
							cdfSyncStatus={cdfSyncStatus}
							cdfSyncMessage={cdfSyncMessage}
							onSyncToCdf={syncToCdf}
							onLoadFromCdf={() => setShowLoadDialog(true)}
							onRequestReset={() => setShowResetDialog(true)}
							onImportFile={handleImportFile}
							onExportConfig={exportConfig}
							fileInputRef={fileInputRef}
							editingAssetClass={editingAssetClass}
							setEditingAssetClass={setEditingAssetClass}
							editingFailureMode={editingFailureMode}
							setEditingFailureMode={setEditingFailureMode}
						/>
					</DataCard>
				</main>
			</div>

			<ConfigConfirmDialogs
				showLoadDialog={showLoadDialog}
				setShowLoadDialog={setShowLoadDialog}
				onLoad={loadFromCdf}
				showResetDialog={showResetDialog}
				setShowResetDialog={setShowResetDialog}
				onReset={handleConfirmReset}
			/>
		</div>
	);
}
