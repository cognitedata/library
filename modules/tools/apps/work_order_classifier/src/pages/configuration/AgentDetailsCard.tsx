import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import { AlertCircle, Bot, Loader2, RefreshCw } from "lucide-react";
import { useState } from "react";
import { Button } from "@/components/ui";
import { SettingsRow } from "../../components";
import { useAgentBootstrapStatus } from "../../contexts/AgentBootstrapContext";
import { useAgentsList } from "../../hooks/useAgents";

export function AgentDetailsCard() {
	const { data: agents, isLoading, isError, refetch } = useAgentsList();
	const { agentExternalId } = useAgentBootstrapStatus();

	// Find the default agent in the list
	const defaultAgent =
		agents?.find((a) => a.externalId === agentExternalId) ??
		agents?.[0] ??
		null;
	const [instructionsExpanded, setInstructionsExpanded] = useState(false);

	if (isLoading) {
		return (
			<output
				aria-label="Loading agent details"
				className="flex items-center gap-2 rounded-lg border border-border bg-muted/50 px-4 py-3 text-sm text-muted-foreground"
			>
				<Loader2 className="size-4 animate-spin" aria-hidden />
				Loading agent details…
			</output>
		);
	}

	if (isError) {
		return (
			<Alert variant="error">
				<AlertCircle className="size-4" aria-hidden />
				<AlertTitle>Could not load agent details</AlertTitle>
				<AlertDescription className="flex items-center gap-2">
					<span>Failed to fetch agent information from CDF.</span>
					<Button
						variant="outline"
						size="sm"
						onClick={() => void refetch()}
						className="h-7 gap-1"
					>
						<RefreshCw className="size-3" aria-hidden />
						Retry
					</Button>
				</AlertDescription>
			</Alert>
		);
	}

	if (!defaultAgent) {
		return (
			<div className="flex items-center gap-3 rounded-lg border border-dashed border-border bg-muted/30 px-4 py-5 text-sm text-muted-foreground">
				<Bot className="size-5 shrink-0 opacity-40" aria-hidden />
				<span>
					No agent found in CDF. Deploy the work_order_classifier Toolkit module
					to create it.
				</span>
			</div>
		);
	}

	return (
		<div className="space-y-0">
			<SettingsRow label="Name">
				<p className="text-sm font-medium">{defaultAgent.name}</p>
			</SettingsRow>
			<SettingsRow label="External ID">
				<p className="font-mono text-xs text-muted-foreground break-all">
					{defaultAgent.externalId}
				</p>
			</SettingsRow>
			<SettingsRow label="Model">
				<p className="text-sm">
					{defaultAgent.model ?? (
						<span className="italic text-muted-foreground">not set</span>
					)}
				</p>
			</SettingsRow>
			<SettingsRow label="Runtime Version">
				<p className="text-sm font-mono">
					{defaultAgent.runtimeVersion ?? (
						<span className="italic text-muted-foreground">
							not set (server default)
						</span>
					)}
				</p>
			</SettingsRow>
			{defaultAgent.instructions && (
				<SettingsRow label="Instructions">
					<div className="space-y-1">
						<p
							className={`whitespace-pre-wrap font-mono text-xs text-muted-foreground ${instructionsExpanded ? "" : "line-clamp-3"}`}
						>
							{defaultAgent.instructions}
						</p>
						<Button
							type="button"
							variant="ghost"
							size="sm"
							onClick={() => setInstructionsExpanded((v) => !v)}
							className="h-auto px-0 text-xs text-primary underline-offset-2 hover:bg-transparent hover:underline"
						>
							{instructionsExpanded ? "Show less" : "Show more"}
						</Button>
					</div>
				</SettingsRow>
			)}
		</div>
	);
}
