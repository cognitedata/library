import { SelectItem } from "@/components/ui";

interface RuntimeOption {
	version: string;
	releaseStage?: string;
}

interface AgentRuntimeOptionsProps {
	stableRuntimes: RuntimeOption[];
	previewRuntimes: RuntimeOption[];
}

export function AgentRuntimeOptions({
	stableRuntimes,
	previewRuntimes,
}: AgentRuntimeOptionsProps) {
	return (
		<>
			<SelectItem value="" className="text-xs italic text-muted-foreground">
				Server default
			</SelectItem>
			{stableRuntimes.length > 0 && (
				<>
					<div className="px-2 py-1 text-[10px] font-semibold uppercase tracking-wide text-muted-foreground">
						Stable
					</div>
					{stableRuntimes.map((runtime) => (
						<SelectItem
							key={runtime.version}
							value={runtime.version}
							className="text-xs font-mono"
						>
							{runtime.version}
						</SelectItem>
					))}
				</>
			)}
			{previewRuntimes.length > 0 && (
				<>
					<div className="px-2 py-1 text-[10px] font-semibold uppercase tracking-wide text-muted-foreground">
						Preview
					</div>
					{previewRuntimes.map((runtime) => (
						<SelectItem
							key={runtime.version}
							value={runtime.version}
							className="text-xs font-mono"
						>
							{runtime.version}
						</SelectItem>
					))}
				</>
			)}
		</>
	);
}
