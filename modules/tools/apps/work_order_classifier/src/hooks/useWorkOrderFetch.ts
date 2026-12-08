/**
 * Thin React adapter over WorkOrderFetchViewModel.
 */

import { useCallback, useRef, useSyncExternalStore } from "react";
import { useSDK } from "@/utils/react";
import { useServices } from "../contexts/ServiceContext";
import type { WorkOrder } from "../types";
import { WorkOrderFetchViewModel } from "../viewmodels/WorkOrderFetchViewModel";
import { useConfig } from "./useConfig";

export interface WorkOrderFetchState {
	selectedWorkOrder: WorkOrder | null;
	setSelectedWorkOrder: (wo: WorkOrder | null) => void;
	recentWorkOrders: WorkOrder[];
	recentLimit: number;
	setRecentLimit: (n: number) => void;
	recentAssetClasses: string[];
	setRecentAssetClasses: React.Dispatch<React.SetStateAction<string[]>>;
	workOrderIdLookup: string;
	setWorkOrderIdLookup: (v: string) => void;
	isFetching: boolean;
	fetchError: string | null;
	fetchById: () => Promise<void>;
	fetchRecent: () => Promise<void>;
}

export function useWorkOrderFetch(): WorkOrderFetchState {
	const { sdk } = useSDK();
	const { config } = useConfig();
	const { classifier } = useServices();

	const configRef = useRef(config);
	configRef.current = config;

	const vmRef = useRef<WorkOrderFetchViewModel | null>(null);
	if (!vmRef.current) {
		vmRef.current = new WorkOrderFetchViewModel(
			classifier,
			() => configRef.current
		);
	}
	const vm = vmRef.current;

	const state = useSyncExternalStore(vm.subscribe, vm.getSnapshot);

	return {
		selectedWorkOrder: state.selectedWorkOrder,
		setSelectedWorkOrder: useCallback(
			(wo: WorkOrder | null) => vm.setSelectedWorkOrder(wo),
			[vm]
		),
		recentWorkOrders: state.recentWorkOrders,
		recentLimit: state.recentLimit,
		setRecentLimit: useCallback((n: number) => vm.setRecentLimit(n), [vm]),
		recentAssetClasses: state.recentAssetClasses,
		setRecentAssetClasses: useCallback(
			(classes: string[] | ((prev: string[]) => string[])) =>
				vm.setRecentAssetClasses(classes),
			[vm]
		),
		workOrderIdLookup: state.workOrderIdLookup,
		setWorkOrderIdLookup: useCallback(
			(v: string) => vm.setWorkOrderIdLookup(v),
			[vm]
		),
		isFetching: state.isFetching,
		fetchError: state.fetchError,
		fetchById: useCallback(() => {
			if (!sdk) return Promise.resolve();
			return vm.fetchById();
		}, [sdk, vm]),
		fetchRecent: useCallback(() => {
			if (!sdk) return Promise.resolve();
			return vm.fetchRecent();
		}, [sdk, vm]),
	};
}
