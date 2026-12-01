/**
 * Thin React adapter over EvalSetViewModel.
 */

import { useCallback, useEffect, useRef, useSyncExternalStore } from "react";
import { useSDK } from "@/utils/react";
import { useServices } from "../contexts/ServiceContext";
import type { ClassificationResult, FailureMode, WorkOrder } from "../types";
import { EvalSetViewModel } from "../viewmodels/EvalSetViewModel";
import { useConfig } from "./useConfig";

export interface EvalSetState {
	evalSetSize: number | null;
	alreadyInEvalSet: (workOrder: WorkOrder | null) => boolean;
	addResultToEvalSet: (
		workOrder: WorkOrder,
		fm: FailureMode | null,
		result: ClassificationResult,
		text: string
	) => Promise<{ success: boolean; message?: string }>;
	downloadEvalYaml: () => Promise<void>;
}

export function useEvalSet(): EvalSetState {
	const { sdk } = useSDK();
	const { config } = useConfig();
	const { evalSet, agents } = useServices();

	const configRef = useRef(config);
	configRef.current = config;

	const vmRef = useRef<EvalSetViewModel | null>(null);
	if (!vmRef.current) {
		vmRef.current = new EvalSetViewModel(
			evalSet,
			agents,
			() => configRef.current
		);
	}
	const vm = vmRef.current;

	// Load test names on mount (only when authenticated)
	useEffect(() => {
		if (sdk) {
			vm.loadTestNames();
		}
	}, [sdk, vm]);

	const state = useSyncExternalStore(vm.subscribe, vm.getSnapshot);

	return {
		evalSetSize: state.evalTestNames ? state.evalTestNames.size : null,
		alreadyInEvalSet: useCallback(
			(workOrder: WorkOrder | null) => vm.alreadyInEvalSet(workOrder),
			// VM reads latest state internally, so no deps needed beyond vm stability
			[vm]
		),
		addResultToEvalSet: useCallback(
			(
				workOrder: WorkOrder,
				fm: FailureMode | null,
				result: ClassificationResult,
				text: string
			) => {
				if (!sdk)
					return Promise.resolve({
						success: false,
						message: "Not authenticated",
					});
				return vm.addResultToEvalSet(workOrder, fm, result, text);
			},
			[sdk, vm]
		),
		downloadEvalYaml: useCallback(() => {
			if (!sdk) return Promise.resolve();
			return vm.downloadEvalYaml();
		}, [sdk, vm]),
	};
}
