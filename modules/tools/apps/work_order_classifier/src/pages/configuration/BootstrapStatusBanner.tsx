import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import {
	AlertCircle,
	CheckCircle2,
	Clock,
	Loader2,
	RefreshCw,
} from "lucide-react";
import { Button } from "@/components/ui";
import { useAgentBootstrapStatus } from "../../contexts/AgentBootstrapContext";

export function BootstrapStatusBanner() {
	const { status, message, timestamp, agentExternalId, retry } =
		useAgentBootstrapStatus();

	const timeLabel = timestamp
		? timestamp.toLocaleTimeString([], {
				hour: "2-digit",
				minute: "2-digit",
				second: "2-digit",
			})
		: null;

	if (status === "idle") return null;

	if (status === "checking") {
		return (
			<output
				aria-live="polite"
				className="flex items-center gap-2 rounded-lg border border-border bg-muted/50 px-4 py-3 text-sm text-muted-foreground"
			>
				<Loader2 className="size-4 shrink-0 animate-spin" aria-hidden />
				<span>{message}</span>
			</output>
		);
	}

	if (status === "error") {
		return (
			<Alert variant="error" aria-live="polite">
				<AlertCircle className="size-4" aria-hidden />
				<AlertTitle>Setup failed</AlertTitle>
				<AlertDescription>
					<span>{message}</span>
					{timeLabel && (
						<span className="ml-2 text-xs text-muted-foreground">
							at {timeLabel}
						</span>
					)}
					<div className="mt-2">
						<Button
							variant="outline"
							size="sm"
							onClick={retry}
							className="h-7 gap-1 text-xs"
							aria-label="Retry agent setup"
						>
							<RefreshCw className="size-3" aria-hidden />
							Retry setup
						</Button>
					</div>
				</AlertDescription>
			</Alert>
		);
	}

	return (
		<output
			aria-live="polite"
			className="flex items-start gap-3 rounded-lg border border-border bg-muted/50 px-4 py-3 text-sm text-muted-foreground"
		>
			<CheckCircle2
				className="mt-0.5 size-4 shrink-0 text-muted-foreground"
				aria-hidden
			/>
			<div className="min-w-0">
				<p className="font-medium">Agent ready</p>
				<p className="text-xs opacity-80">{message}</p>
				{agentExternalId && (
					<p
						className="mt-1 font-mono text-xs opacity-60 truncate"
						title={agentExternalId}
					>
						{agentExternalId}
					</p>
				)}
				{timeLabel && (
					<p className="mt-0.5 flex items-center gap-1 text-xs opacity-60">
						<Clock className="size-3" aria-hidden />
						{timeLabel}
					</p>
				)}
			</div>
		</output>
	);
}
