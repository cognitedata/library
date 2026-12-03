/**
 * Thin React adapter over ClassificationViewModel.
 */

import { useCallback, useRef, useSyncExternalStore } from "react";
import { useSDK } from "@/utils/react";
import { useServices } from "../contexts/ServiceContext";
import type { ClassificationResult, RawAgentResponse } from "../types";
import { ClassificationViewModel } from "../viewmodels/ClassificationViewModel";
import { useConfig } from "./useConfig";

export interface ClassificationState {
	workOrderText: string;
	setWorkOrderText: (v: string) => void;
	selectedAssetClass: string;
	setSelectedAssetClass: (v: string) => void;
	classificationResults: ClassificationResult | null;
	rawAgentResponse: RawAgentResponse | null;
	classifiedText: string;
	isClassifying: boolean;
	classifyError: string | null;
	canClassifyManual: boolean;
	isConnected: boolean;
	classify: (text: string, assetClass: string) => Promise<void>;
	writeBackClassification: (
		workOrderExternalId: string,
		failureModeId: string
	) => Promise<{ success: boolean; error?: string }>;
	clearResults: () => void;
}

export function useClassification(): ClassificationState {
	const { sdk } = useSDK();
	const { config } = useConfig();
	const { classifier, agents } = useServices();

	const configRef = useRef(config);
	configRef.current = config;
	const sdkRef = useRef(sdk);
	sdkRef.current = sdk;

	const vmRef = useRef<ClassificationViewModel | null>(null);
	if (!vmRef.current) {
		vmRef.current = new ClassificationViewModel(
			classifier,
			agents,
			() => configRef.current,
			() => sdkRef.current != null
		);
	}
	const vm = vmRef.current;

	const state = useSyncExternalStore(vm.subscribe, vm.getSnapshot);

	return {
		workOrderText: state.workOrderText,
		setWorkOrderText: useCallback((v: string) => vm.setWorkOrderText(v), [vm]),
		selectedAssetClass: state.selectedAssetClass,
		setSelectedAssetClass: useCallback(
			(v: string) => vm.setSelectedAssetClass(v),
			[vm]
		),
		classificationResults: state.classificationResults,
		rawAgentResponse: state.rawAgentResponse,
		classifiedText: state.classifiedText,
		isClassifying: state.isClassifying,
		classifyError: state.classifyError,
		canClassifyManual: vm.canClassifyManual,
		isConnected: vm.isConnected,
		clearResults: useCallback(() => vm.clearResults(), [vm]),
		classify: useCallback(
			(text: string, assetClass: string) => {
				if (!sdk) return Promise.resolve();
				return vm.classify(text, assetClass);
			},
			[sdk, vm]
		),
		writeBackClassification: useCallback(
			(workOrderExternalId: string, failureModeId: string) => {
				if (!sdk) {
					return Promise.resolve({
						success: false,
						error:
							"Not signed in. Sign in to save the classification to Cognite.",
					});
				}
				return vm.writeBackClassification(workOrderExternalId, failureModeId);
			},
			[sdk, vm]
		),
	};
}
