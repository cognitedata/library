import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import { useState } from "react";
import { AlertButton, Loader } from "@/components/ui";
import { useAgentBootstrapStatus } from "../../contexts/AgentBootstrapContext";

/** Inline banner shown when the AI agent isn't confirmed ready yet. */
export function AgentStatusBanner() {
	const { status, retry } = useAgentBootstrapStatus();
	const [dismissed, setDismissed] = useState(false);

	if (dismissed || status === "exists" || status === "idle") return null;

	if (status === "checking") {
		return (
			<Alert aria-live="polite" className="mb-2">
				<AlertDescription className="flex items-center gap-2">
					<Loader size={12} aria-hidden />
					Setting up AI agent… Classification will be available shortly.
				</AlertDescription>
			</Alert>
		);
	}

	return (
		<Alert variant="error" aria-live="polite" className="mb-2">
			<AlertTitle>AI agent unavailable</AlertTitle>
			<AlertDescription className="flex flex-wrap items-center gap-x-3 gap-y-1">
				<span>Agent setup failed — classification may not work.</span>
				<div className="flex gap-2">
					<AlertButton
						type="button"
						onClick={retry}
						aria-label="Retry agent setup"
					>
						Retry setup
					</AlertButton>
					<AlertButton
						type="button"
						onClick={() => setDismissed(true)}
						aria-label="Dismiss agent warning"
					>
						Dismiss
					</AlertButton>
				</div>
			</AlertDescription>
		</Alert>
	);
}
