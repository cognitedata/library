import { Alert, AlertDescription } from "@cognite/aura/components";
import {
	CloudDownload,
	CloudUpload,
	Download,
	FileInput,
	RotateCcw,
} from "lucide-react";
import { Button, Input, Separator } from "@/components/ui";
import type { CdfSyncStatus } from "../../hooks/useConfigSync";

interface GeneralStorageActionsProps {
	cdfSyncStatus: CdfSyncStatus;
	cdfSyncMessage: string;
	onSyncToCdf: () => void;
	onLoadFromCdf: () => void;
	onRequestReset: () => void;
	onImportFile: (e: React.ChangeEvent<HTMLInputElement>) => void;
	onExportConfig: () => void;
	fileInputRef: React.RefObject<HTMLInputElement | null>;
}

/** CDF, file, and reset controls for the general configuration section. */
export function GeneralStorageActions({
	cdfSyncStatus,
	cdfSyncMessage,
	onSyncToCdf,
	onLoadFromCdf,
	onRequestReset,
	onImportFile,
	onExportConfig,
	fileInputRef,
}: GeneralStorageActionsProps) {
	const isSyncing = cdfSyncStatus === "loading";

	return (
		<div className="space-y-4">
			<div className="space-y-1.5">
				<p className="text-xs font-medium text-muted-foreground">
					Cognite Data Fusion
				</p>
				<div className="flex flex-wrap gap-2">
					<Button
						variant="outline"
						size="sm"
						onClick={onSyncToCdf}
						disabled={isSyncing}
						className="gap-1.5"
						aria-label="Save configuration to Cognite Data Fusion"
						title="Upload your settings to CDF so other users and devices can access them"
					>
						<CloudUpload className="size-4" aria-hidden />
						Save to Cognite
					</Button>
					<Button
						variant="outline"
						size="sm"
						onClick={onLoadFromCdf}
						disabled={isSyncing}
						className="gap-1.5"
						aria-label="Load shared configuration from Cognite Data Fusion"
						title="Download the shared configuration from CDF. This will replace your local settings."
					>
						<CloudDownload className="size-4" aria-hidden />
						Load from Cognite
					</Button>
				</div>
			</div>

			<div className="space-y-1.5">
				<p className="text-xs font-medium text-muted-foreground">File</p>
				<div className="flex flex-wrap gap-2">
					<Button
						variant="outline"
						size="sm"
						onClick={() => fileInputRef.current?.click()}
						className="gap-1.5"
						aria-label="Import configuration from a JSON file"
						title="Import settings from a previously exported JSON configuration file"
					>
						<FileInput className="size-4" aria-hidden />
						Import file
					</Button>
					<Input
						ref={fileInputRef}
						type="file"
						accept=".json,application/json"
						className="hidden"
						onChange={onImportFile}
						aria-label="Config file input"
						tabIndex={-1}
					/>
					<Button
						variant="outline"
						size="sm"
						onClick={onExportConfig}
						className="gap-1.5"
						title="Download your current configuration as a JSON file for backup or sharing"
					>
						<Download className="size-4" aria-hidden />
						Export config
					</Button>
				</div>
			</div>

			{cdfSyncStatus !== "idle" && cdfSyncMessage && (
				<div aria-live="polite">
					{cdfSyncStatus === "loading" && (
						<p className="text-sm text-muted-foreground">Syncing…</p>
					)}
					{cdfSyncStatus === "success" && (
						<Alert aria-live="polite">
							<AlertDescription>{cdfSyncMessage}</AlertDescription>
						</Alert>
					)}
					{cdfSyncStatus === "error" && (
						<Alert variant="error" aria-live="polite">
							<AlertDescription>{cdfSyncMessage}</AlertDescription>
						</Alert>
					)}
				</div>
			)}

			<Separator />
			<div className="space-y-2 py-1">
				<p className="text-xs font-semibold text-foreground">Danger zone</p>
				<p className="text-xs text-muted-foreground">
					Resetting will discard your current settings and reload the
					configuration from Cognite, or fall back to the sample configuration.
				</p>
				<Button
					variant="outline"
					size="sm"
					onClick={onRequestReset}
					className="gap-1.5 border-destructive text-destructive"
					aria-label="Reset configuration to defaults"
					title="Discard current settings and reload from Cognite or sample configuration"
				>
					<RotateCcw className="size-4" aria-hidden />
					Reset to defaults
				</Button>
			</div>
		</div>
	);
}
