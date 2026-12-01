/**
 * View model for fetching work orders from CDF by ID or as a recent list.
 */

import type { IClassifierService } from "../services/interfaces";
import type { ConfigData, WorkOrder } from "../types";
import { BaseViewModel } from "./BaseViewModel";

export interface WorkOrderFetchState {
	selectedWorkOrder: WorkOrder | null;
	recentWorkOrders: WorkOrder[];
	recentLimit: number;
	recentAssetClasses: string[];
	workOrderIdLookup: string;
	isFetching: boolean;
	fetchError: string | null;
}

export class WorkOrderFetchViewModel extends BaseViewModel<WorkOrderFetchState> {
	constructor(
		private classifierService: IClassifierService,
		private getConfig: () => ConfigData
	) {
		super({
			selectedWorkOrder: null,
			recentWorkOrders: [],
			recentLimit: 100,
			recentAssetClasses: [],
			workOrderIdLookup: "",
			isFetching: false,
			fetchError: null,
		});
	}

	setSelectedWorkOrder(wo: WorkOrder | null): void {
		this.setState({ selectedWorkOrder: wo });
	}

	setRecentLimit(n: number): void {
		this.setState({ recentLimit: n });
	}

	setRecentAssetClasses(
		classes: string[] | ((prev: string[]) => string[])
	): void {
		if (typeof classes === "function") {
			this.setState((prev) => ({
				recentAssetClasses: classes(prev.recentAssetClasses),
			}));
		} else {
			this.setState({ recentAssetClasses: classes });
		}
	}

	setWorkOrderIdLookup(v: string): void {
		this.setState({ workOrderIdLookup: v });
	}

	async fetchById(): Promise<void> {
		const { workOrderIdLookup } = this.getState();
		if (!workOrderIdLookup.trim()) return;
		const config = this.getConfig();
		this.setState({ isFetching: true, fetchError: null });
		try {
			const wo = await this.classifierService.getWorkOrderById(
				config,
				workOrderIdLookup.trim()
			);
			this.setState({ selectedWorkOrder: wo ?? null, isFetching: false });
		} catch (err) {
			this.setState({
				fetchError:
					err instanceof Error ? err.message : "Failed to fetch work order",
				isFetching: false,
			});
		}
	}

	async fetchRecent(): Promise<void> {
		const { recentLimit, recentAssetClasses } = this.getState();
		const config = this.getConfig();
		this.setState({ isFetching: true, fetchError: null });
		try {
			const list = await this.classifierService.getWorkOrdersWithAssetFilter(
				config,
				recentLimit,
				recentAssetClasses
			);
			this.setState({ recentWorkOrders: list, isFetching: false });
		} catch (err) {
			this.setState({
				fetchError:
					err instanceof Error
						? err.message
						: "Failed to fetch recent work orders",
				isFetching: false,
			});
		}
	}
}
