/**
 * View model for managing the evaluation set.
 */

import type { IAgentsService, IEvalSetService } from "../services/interfaces";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	WorkOrder,
} from "../types";
import { BaseViewModel } from "./BaseViewModel";

export interface EvalSetVMState {
	evalTestNames: Set<string> | null;
}

export class EvalSetViewModel extends BaseViewModel<EvalSetVMState> {
	constructor(
		private evalSetService: IEvalSetService,
		private agentsService: IAgentsService,
		private getConfig: () => ConfigData
	) {
		super({ evalTestNames: null });
	}

	get evalSetSize(): number | null {
		const { evalTestNames } = this.getState();
		return evalTestNames ? evalTestNames.size : null;
	}

	async loadTestNames(): Promise<void> {
		try {
			const names = await this.evalSetService.getTestNames();
			this.setState({ evalTestNames: names });
		} catch {
			/* ignore – eval set is optional */
		}
	}

	alreadyInEvalSet(workOrder: WorkOrder | null): boolean {
		const { evalTestNames } = this.getState();
		if (!evalTestNames || !workOrder) return false;
		return evalTestNames.has(
			this.evalSetService.getTestNameForWorkOrder(workOrder)
		);
	}

	async addResultToEvalSet(
		workOrder: WorkOrder,
		fm: FailureMode | null,
		result: ClassificationResult,
		text: string
	): Promise<{ success: boolean; message?: string }> {
		const agentId = this.agentsService.getDefaultAgentExternalId();
		const details = await this.agentsService.getAgentDetails(agentId);
		const model = details?.model ?? "unknown";
		const config = this.getConfig();
		const res = await this.evalSetService.addToEvalSet(
			config,
			workOrder,
			{
				failure_mode_name: fm?.name ?? result.failure_mode_name ?? "",
				reasoning: result.reasoning ?? "",
			},
			text,
			model,
			agentId
		);
		const testName = res.test_name;
		if (res.success && testName) {
			this.setState((prev) => {
				const next = new Set(prev.evalTestNames);
				next.add(testName);
				return { evalTestNames: next };
			});
		}
		return res;
	}

	async downloadEvalYaml(): Promise<void> {
		const content = await this.evalSetService.getYamlContent();
		if (!content) return;
		const blob = new Blob([content], { type: "text/yaml" });
		const url = URL.createObjectURL(blob);
		const a = document.createElement("a");
		a.href = url;
		a.download = "work_order_classifier_eval_set.yaml";
		a.click();
		URL.revokeObjectURL(url);
	}
}
