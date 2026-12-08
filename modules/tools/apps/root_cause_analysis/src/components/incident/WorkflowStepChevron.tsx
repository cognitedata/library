import { IconCheck } from "@tabler/icons-react";

import { cn } from "@/lib/utils";
import { chevronClipPath, type WorkflowStep } from "./workflowSteps";

interface WorkflowStepChevronProps {
	step: WorkflowStep;
	index: number;
	totalSteps: number;
	isComplete: boolean;
	isCurrent: boolean;
	isNavigable: boolean;
	onSelect: () => void;
}

export function WorkflowStepChevron({
	step,
	index,
	totalSteps,
	isComplete,
	isCurrent,
	isNavigable,
	onSelect,
}: WorkflowStepChevronProps) {
	const isFirst = index === 0;
	const isLast = index === totalSteps - 1;
	const Icon = step.icon;
	const isReachable = isNavigable && !isCurrent;
	const isUnreachable = !isNavigable;

	return (
		<li
			className={cn("relative min-w-0 flex-1", !isFirst && "-ml-1")}
			style={{
				zIndex: totalSteps - index,
				filter: "drop-shadow(0 0 0.75px rgba(0,0,0,0.3))",
			}}
		>
			<button
				type="button"
				disabled={!isNavigable}
				data-unreachable={isUnreachable ? "" : undefined}
				aria-current={isCurrent ? "step" : undefined}
				onClick={() => {
					if (isNavigable) {
						onSelect();
					}
				}}
				className={cn(
					"relative flex h-full w-full items-center gap-2.5 py-2 transition-colors",
					isFirst ? "pl-4" : "pl-7",
					isLast ? "pr-4" : "pr-6",
					isNavigable && "cursor-pointer",
					isUnreachable &&
						"cursor-default bg-(--workflow-step-unreachable-background,var(--muted-background)) text-(--workflow-step-unreachable-foreground,var(--muted-foreground)) disabled:opacity-100",
					isCurrent && "bg-(--workflow-step-current-background) shadow-sm",
					isReachable && "bg-secondary-background",
					isReachable && "hover:bg-secondary-background-hover"
				)}
				style={{ clipPath: chevronClipPath(isFirst, isLast) }}
			>
				<span className="relative flex min-w-0 flex-1 items-center gap-2.5">
					{isComplete && !isCurrent ? (
						<div className="flex size-8 shrink-0 items-center justify-center rounded-full bg-active-background">
							<IconCheck
								className="size-4 text-foreground-on-active"
								stroke={2.5}
								aria-hidden
							/>
						</div>
					) : isCurrent ? (
						<div className="flex size-8 shrink-0 items-center justify-center rounded-full bg-primary-background">
							<span className="text-sm font-bold text-foreground-on-primary">
								{index + 1}
							</span>
						</div>
					) : (
						<div
							className={cn(
								"flex size-8 shrink-0 items-center justify-center rounded-full border-2 border-current",
								isReachable ? "text-foreground" : "text-inherit"
							)}
						>
							<span className="text-sm font-semibold">{index + 1}</span>
						</div>
					)}

					<div className="flex min-w-0 items-center gap-1.5">
						<Icon
							className={cn(
								"size-5 shrink-0",
								isCurrent && "text-primary-background",
								isReachable && isComplete && "text-active-background",
								isReachable && !isComplete && "text-primary-background",
								isUnreachable && "text-inherit"
							)}
							aria-hidden
						/>
						<span
							className={cn(
								"truncate text-sm font-medium",
								isCurrent && "font-semibold text-foreground",
								isReachable && "text-foreground",
								isUnreachable && "text-inherit"
							)}
						>
							{step.label}
						</span>
					</div>
				</span>
			</button>
		</li>
	);
}
