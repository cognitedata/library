/**
 * Classification results: failure mode, explanation, work order text, eval set & write-back actions.
 * All CDF interactions are delegated to callbacks supplied by the parent hook (useClassifier).
 */

import { useState } from "react";
import { getFailureModeById } from "../lib/classifier";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	RawAgentResponse,
	WorkOrder,
} from "../types";
import { ResultsClassificationBody } from "./ResultsClassificationBody";
import { ResultsFollowUp } from "./ResultsFollowUp";

interface ResultsPanelProps {
	result: ClassificationResult;
	rawResponse: RawAgentResponse | null;
	failureModes: FailureMode[];
	classifiedText: string;
	selectedWorkOrder: WorkOrder | null;
	config: ConfigData;
	/** Whether a CDF session is active (gates write-back / eval UI). */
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
	) => Promise<{ success: boolean }>;
}

export function ResultsPanel({
	result,
	rawResponse,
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
}: ResultsPanelProps) {
	const failureModeId = result.failure_mode_external_id;
	const fm = failureModeId
		? getFailureModeById(failureModes, failureModeId)
		: null;
	const [writingBack, setWritingBack] = useState(false);
	const [writeBackResult, setWriteBackResult] = useState<"ok" | "err" | null>(
		null
	);
	const [evalSetError, setEvalSetError] = useState<string | null>(null);

	const handleAddToEvalSet = async () => {
		if (!selectedWorkOrder) return;
		setEvalSetError(null);
		try {
			const res = await onAddToEvalSet(
				selectedWorkOrder,
				fm,
				result,
				classifiedText
			);
			if (!res.success) {
				setEvalSetError(res.message ?? "Failed to add to eval set");
			}
		} catch (err) {
			setEvalSetError(
				err instanceof Error ? err.message : "Failed to add to eval set"
			);
		}
	};

	const handleWriteBack = async () => {
		if (!selectedWorkOrder || !failureModeId) return;
		setWritingBack(true);
		setWriteBackResult(null);
		try {
			const res = await onWriteBack(
				selectedWorkOrder.externalId ?? selectedWorkOrder.id ?? "",
				failureModeId
			);
			setWriteBackResult(res.success ? "ok" : "err");
		} finally {
			setWritingBack(false);
		}
	};

	return (
		<div className="flex flex-col gap-6 text-base leading-relaxed">
			<ResultsClassificationBody
				result={result}
				classifiedName={
					fm?.name ?? result.failure_mode_name ?? failureModeId ?? ""
				}
				rawResponse={rawResponse}
			/>

			{selectedWorkOrder?.externalId && (
				<p className="text-sm text-muted-foreground">
					<span className="font-medium text-foreground">Work order ID:</span>{" "}
					{selectedWorkOrder.externalId}
				</p>
			)}

			{failureModeId && selectedWorkOrder && isConnected && (
				<ResultsFollowUp
					failureModeName={
						fm?.name ?? result.failure_mode_name ?? failureModeId
					}
					selectedWorkOrder={selectedWorkOrder}
					classificationField={config.work_order_classification_field}
					evalSetSize={evalSetSize}
					alreadyInEvalSet={alreadyInEvalSet}
					evalSetError={evalSetError}
					writingBack={writingBack}
					writeBackResult={writeBackResult}
					onAddToEvalSet={handleAddToEvalSet}
					onDownloadEvalYaml={onDownloadEvalYaml}
					onWriteBack={handleWriteBack}
				/>
			)}
		</div>
	);
}
