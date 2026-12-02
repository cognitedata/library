import { Alert, AlertDescription } from "@cognite/aura/components";
import { useId } from "react";
import {
	AlertDialog,
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
	AlertDialogTrigger,
	Button,
	Separator,
} from "@/components/ui";
import type { WorkOrder } from "../types";

export function ResultsFollowUp({
	failureModeName,
	selectedWorkOrder,
	classificationField,
	evalSetSize,
	alreadyInEvalSet,
	addingToEvalSet,
	evalSetError,
	writingBack,
	writeBackResult,
	writeBackError,
	onAddToEvalSet,
	onDownloadEvalYaml,
	onWriteBack,
}: {
	failureModeName: string;
	selectedWorkOrder: WorkOrder;
	classificationField: string | null | undefined;
	evalSetSize: number | null;
	alreadyInEvalSet: boolean;
	addingToEvalSet: boolean;
	evalSetError: string | null;
	writingBack: boolean;
	writeBackResult: "ok" | "err" | null;
	writeBackError: string | null;
	onAddToEvalSet: () => void;
	onDownloadEvalYaml: () => void;
	onWriteBack: () => void;
}) {
	const addedDescriptionId = useId();
	const field = classificationField?.trim();
	return (
		<>
			<Separator />
			<div className="flex flex-wrap items-start gap-8">
				<div className="flex min-w-0 flex-1 flex-col gap-2">
					<p className="text-sm font-medium text-muted-foreground">
						Evaluation dataset
					</p>
					<div className="flex flex-wrap items-center gap-2">
						<span
							className={alreadyInEvalSet ? "group/eval relative" : undefined}
						>
							<Button
								variant="secondary"
								size="sm"
								disabled={addingToEvalSet}
								aria-disabled={alreadyInEvalSet ? true : undefined}
								aria-describedby={
									alreadyInEvalSet ? addedDescriptionId : undefined
								}
								onClick={(event) => {
									if (alreadyInEvalSet) {
										event.preventDefault();
										return;
									}
									onAddToEvalSet();
								}}
							>
								{alreadyInEvalSet
									? "Added to eval set"
									: addingToEvalSet
										? "Adding to eval set..."
										: "Add to eval set"}
							</Button>
							{alreadyInEvalSet && (
								<>
									<span id={addedDescriptionId} className="sr-only">
										This work order is already in the eval set
									</span>
									<span
										role="tooltip"
										className="pointer-events-none absolute bottom-full left-0 z-50 mb-2 whitespace-nowrap rounded bg-foreground px-2 py-1 text-xs text-background opacity-0 shadow transition-opacity group-hover/eval:opacity-100 group-focus-within/eval:opacity-100"
									>
										This work order is already in the eval set
									</span>
								</>
							)}
						</span>
						<Button variant="outline" size="sm" onClick={onDownloadEvalYaml}>
							Download eval set YAML
						</Button>
					</div>
					{evalSetError && (
						<Alert variant="error" aria-live="polite">
							<AlertDescription>{evalSetError}</AlertDescription>
						</Alert>
					)}
					<p className="text-sm text-muted-foreground">
						Current eval set size: {evalSetSize ?? "—"} tests
					</p>
				</div>

				{field && (
					<div className="flex min-w-0 flex-1 flex-col gap-2 border-l border-border pl-8">
						<p className="text-sm font-medium text-muted-foreground">
							Write-back
						</p>
						<div className="flex flex-wrap items-center gap-2">
							<AlertDialog>
								<AlertDialogTrigger asChild>
									<Button
										size="sm"
										disabled={writingBack}
										aria-label="Save classification back to work order in CDF"
										aria-busy={writingBack}
									>
										{writingBack ? "Saving..." : "Save classification to CDF"}
									</Button>
								</AlertDialogTrigger>
								<AlertDialogContent>
									<AlertDialogHeader>
										<AlertDialogTitle>
											Save classification to CDF?
										</AlertDialogTitle>
										<AlertDialogDescription>
											This will write{" "}
											<span className="font-medium text-foreground">
												{failureModeName}
											</span>{" "}
											to field{" "}
											<code className="rounded bg-muted px-1 py-0.5 text-xs">
												{field}
											</code>{" "}
											on work order{" "}
											<span className="font-medium text-foreground">
												{selectedWorkOrder?.externalId ?? selectedWorkOrder?.id}
											</span>{" "}
											in Cognite Data Fusion. This may affect downstream
											processes.
										</AlertDialogDescription>
									</AlertDialogHeader>
									<AlertDialogFooter>
										<AlertDialogCancel>Cancel</AlertDialogCancel>
										<AlertDialogAction onClick={onWriteBack}>
											Save classification
										</AlertDialogAction>
									</AlertDialogFooter>
								</AlertDialogContent>
							</AlertDialog>
						</div>
						{writeBackResult === "ok" && (
							<Alert aria-live="polite">
								<AlertDescription>
									Classification saved successfully.
								</AlertDescription>
							</Alert>
						)}
						{writeBackResult === "err" && (
							<Alert variant="error" aria-live="polite">
								<AlertDescription>
									{writeBackError ?? "Update failed. Please try again."}
								</AlertDescription>
							</Alert>
						)}
						<p className="text-xs text-muted-foreground">Field: {field}</p>
					</div>
				)}
			</div>
		</>
	);
}
