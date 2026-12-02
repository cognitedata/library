/**
 * View model for AI classification state and CDF write-back.
 */

import { filterFailureModesByAssetClass } from "../lib/classifier";
import type {
	IAgentsService,
	IClassifierService,
} from "../services/interfaces";
import type {
	ClassificationResult,
	ConfigData,
	RawAgentResponse,
} from "../types";
import { BaseViewModel } from "./BaseViewModel";

export interface ClassificationVMState {
	workOrderText: string;
	selectedAssetClass: string;
	classificationResults: ClassificationResult | null;
	rawAgentResponse: RawAgentResponse | null;
	classifiedText: string;
	isClassifying: boolean;
	classifyError: string | null;
}

export class ClassificationViewModel extends BaseViewModel<ClassificationVMState> {
	/** Bumped by every classify() and clearResults(); older in-flight calls are ignored. */
	private classifySeq = 0;

	constructor(
		private classifierService: IClassifierService,
		private agentsService: IAgentsService,
		private getConfig: () => ConfigData,
		private getIsConnected: () => boolean = () => false
	) {
		super({
			workOrderText: "",
			selectedAssetClass: "Unknown",
			classificationResults: null,
			rawAgentResponse: null,
			classifiedText: "",
			isClassifying: false,
			classifyError: null,
		});
	}

	setWorkOrderText(v: string): void {
		this.setState({ workOrderText: v });
	}

	setSelectedAssetClass(v: string): void {
		this.setState({ selectedAssetClass: v });
	}

	/** True when a CDF SDK client is available for write-back and classification. */
	get isConnected(): boolean {
		return this.getIsConnected();
	}

	get canClassifyManual(): boolean {
		const { workOrderText, selectedAssetClass } = this.getState();
		const config = this.getConfig();
		const failureModes = config.failure_modes ?? [];
		const available = filterFailureModesByAssetClass(
			failureModes,
			selectedAssetClass
		);
		return workOrderText.trim().length > 0 && available.length > 0;
	}

	async classify(text: string, assetClass: string): Promise<void> {
		if (!text.trim()) return;
		const config = this.getConfig();
		const agentId = this.agentsService.getDefaultAgentExternalId();
		this.classifySeq += 1;
		const seq = this.classifySeq;
		this.setState({
			isClassifying: true,
			classificationResults: null,
			rawAgentResponse: null,
			classifyError: null,
		});
		try {
			const raw = await this.classifierService.classifyWorkOrder(
				config,
				text,
				assetClass,
				agentId
			);
			if (seq !== this.classifySeq) return;
			const result = this.classifierService.extractResult(raw, config);
			this.setState({
				rawAgentResponse: raw,
				classificationResults: result,
				classifiedText: text,
				isClassifying: false,
			});
		} catch (err) {
			if (seq !== this.classifySeq) return;
			this.setState({
				classifyError:
					err instanceof Error ? err.message : "Classification failed",
				isClassifying: false,
			});
		}
	}

	/** Drops current results and discards any classify() call that is still in flight. */
	clearResults(): void {
		this.classifySeq += 1;
		this.setState({
			classificationResults: null,
			rawAgentResponse: null,
			classifiedText: "",
			classifyError: null,
			isClassifying: false,
		});
	}

	async writeBackClassification(
		workOrderExternalId: string,
		failureModeId: string
	): Promise<{ success: boolean; error?: string }> {
		const config = this.getConfig();
		return this.classifierService.updateClassification(
			config,
			workOrderExternalId,
			failureModeId
		);
	}
}
