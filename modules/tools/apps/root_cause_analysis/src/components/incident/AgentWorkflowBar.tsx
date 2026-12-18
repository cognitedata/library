import { Button } from "@cognite/aura/components/button";
import { IconRefresh } from "@tabler/icons-react";

import { InvestigationProgressConfirmDialog } from "@/components/investigation/InvestigationProgressConfirmDialog";
import { useAgentWorkflowBarViewModel } from "@/hooks/useAgentWorkflowBarViewModel";
import { WorkflowStepChevron } from "./WorkflowStepChevron";
import { INVESTIGATION_STEPS } from "./workflowSteps";

export function AgentWorkflowBar() {
	const {
		isVisible,
		currentStepIndex,
		maxReachableIndex,
		progressValue,
		progressPercent,
		isResetDialogOpen,
		setIsResetDialogOpen,
		openResetDialog,
		confirmReset,
		isStepNavigable,
		handleStepClick,
	} = useAgentWorkflowBarViewModel(INVESTIGATION_STEPS.length);

	if (!isVisible) {
		return null;
	}

	return (
		<nav
			aria-label="Investigation workflow"
			className="relative w-full shrink-0 border-b border-border bg-background"
		>
			<span className="sr-only">
				Step {progressValue} of {INVESTIGATION_STEPS.length}
			</span>
			<div data-testid="workflow-bar-container" className="w-full px-6 pt-2">
				<div className="flex items-stretch gap-2">
					<ol className="flex min-w-0 flex-1 list-none items-stretch p-0">
						{INVESTIGATION_STEPS.map((step, index) => (
							<WorkflowStepChevron
								key={step.id}
								step={step}
								index={index}
								totalSteps={INVESTIGATION_STEPS.length}
								isComplete={index < maxReachableIndex}
								isCurrent={currentStepIndex === index}
								isNavigable={isStepNavigable(index)}
								onSelect={() => {
									void handleStepClick(step.page, index);
								}}
							/>
						))}
					</ol>
					<Button
						type="button"
						variant="ghost"
						aria-label="New RCA"
						title="Start a new RCA (discard current RCA)"
						onClick={openResetDialog}
						className="shrink-0 self-center"
					>
						<IconRefresh className="size-4" aria-hidden />
					</Button>
				</div>
				<div
					className="mt-2 h-0.5 w-full bg-border"
					role="progressbar"
					aria-valuenow={progressValue}
					aria-valuemin={1}
					aria-valuemax={INVESTIGATION_STEPS.length}
					aria-label="Investigation workflow progress"
				>
					<div
						data-testid="workflow-progress"
						className="h-full bg-[linear-gradient(to_right,var(--workflow-progress-start),var(--workflow-progress-end))] transition-all duration-500 ease-out"
						style={{ width: `${progressPercent}%` }}
					/>
				</div>
			</div>
			<InvestigationProgressConfirmDialog
				open={isResetDialogOpen}
				onOpenChange={setIsResetDialogOpen}
				onConfirm={confirmReset}
				title="Start a new RCA?"
				description="This will discard the entire current RCA, including all of its progress and selections. This action cannot be undone."
				confirmLabel="Start New RCA"
			/>
		</nav>
	);
}
