import { Alert, AlertDescription, AlertTitle } from "@cognite/aura/components";
import { LayoutGrid, Sparkles } from "lucide-react";
import {
	BentoCell,
	DataCard,
	EmptyState,
	ResultsPanel,
} from "../../components";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	RawAgentResponse,
	WorkOrder,
} from "../../types";

interface ClassificationResultsCardProps {
	classifyError: string | null;
	classificationResults: ClassificationResult | null;
	rawAgentResponse: RawAgentResponse | null;
	failureModes: FailureMode[];
	classifiedText: string;
	selectedWorkOrder: WorkOrder | null;
	config: ConfigData;
	isConnected: boolean;
	evalSetSize: number | null;
	alreadyInEvalSet: boolean;
	onAddToEvalSet: (
		workOrder: WorkOrder,
		fm: FailureMode | null,
		result: ClassificationResult,
		text: string
	) => Promise<{ success: boolean; message?: string }>;
	onDownloadEvalYaml: () => Promise<void>;
	onWriteBack: (
		workOrderExternalId: string,
		failureModeId: string
	) => Promise<{ success: boolean; error?: string }>;
}

export function ClassificationResultsCard({
	classifyError,
	classificationResults,
	rawAgentResponse,
	failureModes,
	classifiedText,
	selectedWorkOrder,
	config,
	isConnected,
	evalSetSize,
	alreadyInEvalSet,
	onAddToEvalSet,
	onDownloadEvalYaml,
	onWriteBack,
}: ClassificationResultsCardProps) {
	return (
		<BentoCell>
			<DataCard
				icon={Sparkles}
				title="Classification Results"
				badge={classificationResults ? "Classification" : undefined}
				variant={classificationResults ? "success" : "default"}
			>
				{classifyError && (
					<Alert variant="error" className="mb-4" aria-live="polite">
						<AlertTitle>Classification failed</AlertTitle>
						<AlertDescription>{classifyError}</AlertDescription>
					</Alert>
				)}
				{classificationResults ? (
					<ResultsPanel
						result={classificationResults}
						rawResponse={rawAgentResponse}
						failureModes={failureModes}
						classifiedText={classifiedText}
						selectedWorkOrder={selectedWorkOrder}
						config={config}
						isConnected={isConnected}
						evalSetSize={evalSetSize}
						alreadyInEvalSet={alreadyInEvalSet}
						onAddToEvalSet={onAddToEvalSet}
						onDownloadEvalYaml={onDownloadEvalYaml}
						onWriteBack={onWriteBack}
					/>
				) : (
					<EmptyState
						icon={LayoutGrid}
						title="No results yet"
						description="Classify a work order above to see the suggested failure mode and reasoning."
					/>
				)}
			</DataCard>
		</BentoCell>
	);
}
