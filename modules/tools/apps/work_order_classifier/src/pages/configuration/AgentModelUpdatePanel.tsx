import { Loader2, RefreshCw } from "lucide-react";
import {
	Button,
	Select,
	SelectContent,
	SelectItem,
	SelectTrigger,
	SelectValue,
} from "@/components/ui";
import { AgentRuntimeOptions } from "./AgentRuntimeOptions";

interface RuntimeOption {
	version: string;
	releaseStage?: string;
}

interface AgentModelUpdatePanelProps {
	selectedModel: string;
	onModelChange: (value: string) => void;
	selectedRuntime: string;
	onRuntimeChange: (value: string) => void;
	models: string[];
	stableRuntimes: RuntimeOption[];
	previewRuntimes: RuntimeOption[];
	isLoadingModels: boolean;
	isLoadingRuntimes: boolean;
	isBusy: boolean;
	isUpdating: boolean;
	onSave: () => void;
	onCancel: () => void;
}

/** Presentational model and runtime picker for an in-place agent update. */
export function AgentModelUpdatePanel({
	selectedModel,
	onModelChange,
	selectedRuntime,
	onRuntimeChange,
	models,
	stableRuntimes,
	previewRuntimes,
	isLoadingModels,
	isLoadingRuntimes,
	isBusy,
	isUpdating,
	onSave,
	onCancel,
}: AgentModelUpdatePanelProps) {
	return (
		<fieldset
			className="min-w-0 rounded-lg border border-border bg-muted/30 p-4 space-y-4"
			aria-label="Update model options"
		>
			<p className="text-xs text-muted-foreground">
				Choose the <strong>model</strong> and <strong>runtime version</strong>.
				This updates the deployed agent in place. A toolkit deploy overwrites
				the change.
			</p>

			<div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
				<div className="space-y-1">
					<label
						className="text-xs font-medium text-muted-foreground"
						htmlFor="update-model-select"
					>
						Model
					</label>
					<Select
						value={selectedModel}
						onValueChange={onModelChange}
						disabled={isLoadingModels || isBusy}
					>
						<SelectTrigger id="update-model-select" className="h-8 text-xs">
							<SelectValue
								placeholder={isLoadingModels ? "Loading…" : "Select model"}
							/>
						</SelectTrigger>
						<SelectContent>
							{models.map((m) => (
								<SelectItem key={m} value={m} className="text-xs font-mono">
									{m}
								</SelectItem>
							))}
						</SelectContent>
					</Select>
				</div>

				<div className="space-y-1">
					<label
						className="text-xs font-medium text-muted-foreground"
						htmlFor="update-runtime-select"
					>
						Runtime Version
					</label>
					<Select
						value={selectedRuntime}
						onValueChange={onRuntimeChange}
						disabled={isLoadingRuntimes || isBusy}
					>
						<SelectTrigger id="update-runtime-select" className="h-8 text-xs">
							<SelectValue
								placeholder={isLoadingRuntimes ? "Loading…" : "Server default"}
							/>
						</SelectTrigger>
						<SelectContent>
							<AgentRuntimeOptions
								stableRuntimes={stableRuntimes}
								previewRuntimes={previewRuntimes}
							/>
						</SelectContent>
					</Select>
				</div>
			</div>

			<div className="flex gap-2 pt-1">
				<Button
					size="sm"
					onClick={onSave}
					disabled={isBusy || !selectedModel}
					className="gap-1.5"
					aria-label="Save model"
				>
					{isUpdating ? (
						<Loader2 className="size-4 animate-spin" aria-hidden />
					) : (
						<RefreshCw className="size-4" aria-hidden />
					)}
					{isUpdating ? "Updating…" : "Save model"}
				</Button>
				<Button
					variant="outline"
					size="sm"
					onClick={onCancel}
					disabled={isBusy}
				>
					Cancel
				</Button>
			</div>
		</fieldset>
	);
}
