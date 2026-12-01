import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import {
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
} from "@/components/ui";
import type { ClassificationResult, RawAgentResponse } from "../types";

const UNABLE_TO_CLASSIFY_MESSAGE =
	"The AI agent could not determine a suitable failure mode for this work order.";

interface ResultsClassificationBodyProps {
	result: ClassificationResult;
	classifiedName: string;
	rawResponse: RawAgentResponse | null;
}

export function ResultsClassificationBody({
	result,
	classifiedName,
	rawResponse,
}: ResultsClassificationBodyProps) {
	if (result.error) {
		return (
			<Alert variant="error" aria-live="polite">
				<AlertTitle>
					{result.error === "Unable to classify"
						? "Unable to classify"
						: "Classification error"}
				</AlertTitle>
				<AlertDescription>
					{result.error === "Unable to classify"
						? UNABLE_TO_CLASSIFY_MESSAGE
						: result.error}
				</AlertDescription>
			</Alert>
		);
	}

	return (
		<>
			<div className="rounded-lg border border-border bg-muted/50 px-4 py-4">
				<p className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
					Classified failure mode
				</p>
				<p className="mt-1.5 text-xl font-semibold text-foreground">
					{classifiedName}
				</p>
			</div>

			<div>
				<p className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
					Explanation
				</p>
				<p className="mt-1.5 text-base text-foreground">
					{result.reasoning ?? ""}
				</p>
			</div>

			{rawResponse?.filtering_metadata?.was_filtered && (
				<Collapsible>
					<CollapsibleTrigger className="cursor-pointer text-sm text-muted-foreground underline hover:text-foreground">
						Filter applied:{" "}
						{rawResponse.filtering_metadata.filtered_failure_modes} of{" "}
						{rawResponse.filtering_metadata.total_failure_modes} failure modes
						(asset class: {rawResponse.filtering_metadata.asset_class_used})
					</CollapsibleTrigger>
					<CollapsibleContent className="mt-2 text-sm text-muted-foreground">
						Failure modes filtered by asset class.
					</CollapsibleContent>
				</Collapsible>
			)}
		</>
	);
}
