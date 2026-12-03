import { Alert, AlertDescription } from "@cognite/aura/components";
import { useState } from "react";
import { useAgentBootstrapStatus } from "../../contexts/AgentBootstrapContext";
import {
	useAgentsList,
	useSupportedModels,
	useSupportedRuntimeVersions,
	useUpdateAgent,
} from "../../hooks/useAgents";
import { AgentActionToolbar } from "./AgentActionToolbar";
import { AgentModelUpdatePanel } from "./AgentModelUpdatePanel";

export function AgentActions() {
	const { agentExternalId } = useAgentBootstrapStatus();
	const { data: agents } = useAgentsList();
	const {
		data: models = [],
		isLoading: isLoadingModels,
		isError: isModelsError,
		error: modelsError,
	} = useSupportedModels();
	const { data: runtimes = [], isLoading: isLoadingRuntimes } =
		useSupportedRuntimeVersions();
	const { mutate: updateModel, isPending: isUpdating } = useUpdateAgent();
	const defaultAgentId = agentExternalId ?? undefined;

	const [showUpdatePanel, setShowUpdatePanel] = useState(false);
	const [selectedModel, setSelectedModel] = useState<string>("");
	const [selectedRuntime, setSelectedRuntime] = useState<string>("");

	const [actionMessage, setActionMessage] = useState<{
		type: "success" | "error";
		text: string;
	} | null>(null);

	const currentAgent = agents?.find((a) => a.externalId === defaultAgentId);
	// Once the list has loaded, the helper agent must be in it to be updated.
	const isAgentMissing = !defaultAgentId || (!!agents && !currentAgent);

	function toggleUpdatePanel() {
		setActionMessage(null);
		setSelectedModel(currentAgent?.model ?? models[0] ?? "");
		setSelectedRuntime(currentAgent?.runtimeVersion ?? "");
		setShowUpdatePanel((v) => !v);
	}

	function handleUpdateConfirm() {
		if (!defaultAgentId || isAgentMissing) return;
		setActionMessage(null);
		updateModel(
			{
				externalId: defaultAgentId,
				params: {
					model: selectedModel || models[0] || "azure/gpt-4o",
					runtimeVersion: selectedRuntime || undefined,
				},
			},
			{
				onSuccess: (wasUpdated) => {
					if (wasUpdated === false) {
						setActionMessage({
							type: "error",
							text: "Agent was not found in Cognite.",
						});
						return;
					}
					setActionMessage({
						type: "success",
						text: "Agent model and runtime updated.",
					});
					setShowUpdatePanel(false);
				},
				onError: (err) =>
					setActionMessage({
						type: "error",
						text: `Failed to update agent: ${err instanceof Error ? err.message : "Unknown error"}`,
					}),
			}
		);
	}

	const stableRuntimes = runtimes.filter((r) => r.releaseStage === "stable");
	const previewRuntimes = runtimes.filter((r) => r.releaseStage === "preview");

	return (
		<div className="space-y-3">
			{actionMessage && (
				<Alert
					variant={actionMessage.type === "error" ? "error" : undefined}
					aria-live="polite"
				>
					<AlertDescription>{actionMessage.text}</AlertDescription>
				</Alert>
			)}
			{isModelsError && (
				<Alert variant="error" aria-live="polite">
					<AlertDescription>
						{modelsError instanceof Error
							? modelsError.message
							: "Could not load supported models."}
					</AlertDescription>
				</Alert>
			)}

			<AgentActionToolbar
				isUpdating={isUpdating}
				isDisabled={isAgentMissing}
				showUpdatePanel={showUpdatePanel}
				onToggleUpdate={toggleUpdatePanel}
			/>

			{showUpdatePanel && (
				<AgentModelUpdatePanel
					selectedModel={selectedModel}
					onModelChange={setSelectedModel}
					selectedRuntime={selectedRuntime}
					onRuntimeChange={setSelectedRuntime}
					models={models}
					stableRuntimes={stableRuntimes}
					previewRuntimes={previewRuntimes}
					isLoadingModels={isLoadingModels}
					isLoadingRuntimes={isLoadingRuntimes}
					isBusy={isUpdating}
					isUpdating={isUpdating}
					onSave={handleUpdateConfirm}
					onCancel={() => setShowUpdatePanel(false)}
				/>
			)}
		</div>
	);
}
