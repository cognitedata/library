import { Separator } from "@/components/ui";
import { AgentActions } from "./AgentActions";
import { AgentDetailsCard } from "./AgentDetailsCard";
import { BootstrapStatusBanner } from "./BootstrapStatusBanner";

export function AgentSection() {
	return (
		<div className="space-y-6" data-testid="agent-section">
			{/* Startup log */}
			<div className="space-y-1.5">
				<p className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
					Startup log
				</p>
				<BootstrapStatusBanner />
			</div>

			<Separator />

			{/* Live agent details */}
			<div className="space-y-1.5">
				<p className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
					Agent details
				</p>
				<AgentDetailsCard />
			</div>

			<Separator />

			{/* Actions */}
			<div className="space-y-1.5">
				<p className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
					Actions
				</p>
				<p className="text-xs text-muted-foreground">
					<strong>Update model and runtime</strong> changes the deployed agent
					in place. A later Toolkit deploy overwrites the change.
				</p>
				<AgentActions />
			</div>
		</div>
	);
}
