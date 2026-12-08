/**
 * Classifier page – input method, fetch, and classification results.
 */

import { useMemo, useRef, useState } from "react";
import { BentoGrid } from "../components";
import { useClassification } from "../hooks/useClassification";
import { useConfig } from "../hooks/useConfig";
import { useEvalSet } from "../hooks/useEvalSet";
import { useWorkOrderFetch } from "../hooks/useWorkOrderFetch";
import { AgentStatusBanner } from "./classifier/AgentStatusBanner";
import { ClassificationResultsCard } from "./classifier/ClassificationResultsCard";
import {
	type InputMethod,
	InputWorkOrderCard,
} from "./classifier/InputWorkOrderCard";
import { useClassifierWorkOrderActions } from "./classifier/useClassifierWorkOrderActions";

export function ClassifierPage() {
	const [inputMethod, setInputMethod] = useState<InputMethod>("manual");
	const [hasFetchedRecent, setHasFetchedRecent] = useState(false);
	const recentListRef = useRef<HTMLDivElement>(null);

	const { config } = useConfig();

	const {
		workOrderText,
		setWorkOrderText,
		selectedAssetClass,
		setSelectedAssetClass,
		classificationResults,
		rawAgentResponse,
		classifiedText,
		isClassifying,
		classifyError,
		canClassifyManual,
		isConnected,
		classify,
		clearResults,
		writeBackClassification,
	} = useClassification();

	const {
		selectedWorkOrder,
		setSelectedWorkOrder,
		recentWorkOrders,
		recentLimit,
		setRecentLimit,
		recentAssetClasses,
		setRecentAssetClasses,
		workOrderIdLookup,
		setWorkOrderIdLookup,
		isFetching,
		fetchError,
		fetchById,
		fetchRecent,
	} = useWorkOrderFetch();

	const {
		evalSetSize,
		alreadyInEvalSet,
		addResultToEvalSet,
		downloadEvalYaml,
	} = useEvalSet();

	const failureModes = useMemo(
		() => config.failure_modes ?? [],
		[config.failure_modes]
	);
	const assetClassNames = useMemo(
		() => ["Unknown", ...(config.asset_classes ?? []).map((ac) => ac.name)],
		[config.asset_classes]
	);
	const canFetch = Boolean(config.work_order_instance_space?.trim());

	const { classifySelected, classifyWorkOrder, rowVirtualizer } =
		useClassifierWorkOrderActions({
			selectedWorkOrder,
			setSelectedWorkOrder,
			classify,
			recentWorkOrders,
			recentListRef,
		});

	const handleInputMethodChange = (method: InputMethod) => {
		if (method === "manual") setSelectedWorkOrder(null);
		setInputMethod(method);
	};

	const classifyManual = () => {
		setSelectedWorkOrder(null);
		return classify(workOrderText, selectedAssetClass);
	};

	const fetchWorkOrderById = () => {
		clearResults();
		return fetchById();
	};

	const fetchRecentWorkOrders = () => {
		clearResults();
		setHasFetchedRecent(true);
		return fetchRecent();
	};

	return (
		<div className="flex min-h-full w-full min-w-0 flex-1 flex-col gap-8">
			<AgentStatusBanner />
			<BentoGrid
				cols={1}
				gap="lg"
				className="h-full min-h-0 flex-1 auto-rows-fr"
			>
				<InputWorkOrderCard
					inputMethod={inputMethod}
					onInputMethodChange={handleInputMethodChange}
					workOrderText={workOrderText}
					onWorkOrderTextChange={setWorkOrderText}
					assetClassNames={assetClassNames}
					selectedAssetClass={selectedAssetClass}
					onAssetClassChange={setSelectedAssetClass}
					canClassifyManual={canClassifyManual}
					isClassifying={isClassifying}
					onClassifyManual={classifyManual}
					workOrderId={workOrderIdLookup}
					onWorkOrderIdChange={setWorkOrderIdLookup}
					canFetch={canFetch}
					isFetching={isFetching}
					onFetchById={fetchWorkOrderById}
					selectedWorkOrder={selectedWorkOrder}
					onClassifySelected={classifySelected}
					onClearSelected={() => setSelectedWorkOrder(null)}
					recentLimit={recentLimit}
					onRecentLimitChange={setRecentLimit}
					recentAssetClasses={recentAssetClasses}
					onRecentAssetClassesChange={setRecentAssetClasses}
					onFetchRecent={fetchRecentWorkOrders}
					fetchError={fetchError}
					hasFetchedRecent={hasFetchedRecent}
					recentWorkOrders={recentWorkOrders}
					failureModes={failureModes}
					listRef={recentListRef}
					rowVirtualizer={rowVirtualizer}
					onClassifyWorkOrder={classifyWorkOrder}
				/>

				<ClassificationResultsCard
					classifyError={classifyError}
					classificationResults={classificationResults}
					rawAgentResponse={rawAgentResponse}
					failureModes={failureModes}
					classifiedText={classifiedText}
					selectedWorkOrder={
						inputMethod === "manual" ? null : selectedWorkOrder
					}
					config={config}
					isConnected={isConnected}
					evalSetSize={evalSetSize}
					alreadyInEvalSet={alreadyInEvalSet(selectedWorkOrder)}
					onAddToEvalSet={addResultToEvalSet}
					onDownloadEvalYaml={downloadEvalYaml}
					onWriteBack={writeBackClassification}
				/>
			</BentoGrid>
		</div>
	);
}
