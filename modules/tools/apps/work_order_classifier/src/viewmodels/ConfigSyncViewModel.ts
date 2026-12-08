/**
 * View model for syncing configuration to/from CDF.
 */

import type { IConfigService } from "../services/interfaces";
import type { ConfigData } from "../types";
import { BaseViewModel } from "./BaseViewModel";

export type CdfSyncStatus = "idle" | "loading" | "success" | "error";

export interface ConfigSyncState {
	cdfSyncStatus: CdfSyncStatus;
	cdfSyncMessage: string;
}

export class ConfigSyncViewModel extends BaseViewModel<ConfigSyncState> {
	constructor(
		private configService: IConfigService,
		private getConfig: () => ConfigData,
		private setConfig: (config: ConfigData) => void
	) {
		super({ cdfSyncStatus: "idle", cdfSyncMessage: "" });
	}

	setError(message: string): void {
		this.setState({ cdfSyncStatus: "error", cdfSyncMessage: message });
	}

	async syncToCdf(): Promise<void> {
		this.setState({ cdfSyncStatus: "loading", cdfSyncMessage: "" });
		try {
			const config = this.getConfig();
			const updated = { ...config, last_updated: new Date().toISOString() };
			await this.configService.saveToCdf(updated);
			this.setConfig(updated);
			this.setState({
				cdfSyncStatus: "success",
				cdfSyncMessage: "Configuration saved to Cognite.",
			});
		} catch (err) {
			this.setState({
				cdfSyncStatus: "error",
				cdfSyncMessage:
					err instanceof Error ? err.message : "Failed to save to Cognite.",
			});
		}
	}

	async loadFromCdf(): Promise<void> {
		this.setState({ cdfSyncStatus: "loading", cdfSyncMessage: "" });
		try {
			const loaded = await this.configService.loadFromCdf();
			if (loaded) {
				this.setConfig(loaded);
				this.setState({
					cdfSyncStatus: "success",
					cdfSyncMessage: "Configuration loaded from Cognite.",
				});
			} else {
				this.setState({
					cdfSyncStatus: "error",
					cdfSyncMessage: "No saved configuration found in Cognite.",
				});
			}
		} catch (err) {
			this.setState({
				cdfSyncStatus: "error",
				cdfSyncMessage:
					err instanceof Error ? err.message : "Failed to load from Cognite.",
			});
		}
	}

	async resetConfig(fallbackConfig: ConfigData): Promise<void> {
		try {
			const loaded = await this.configService.loadFromCdf();
			this.setConfig(loaded ?? fallbackConfig);
		} catch (err) {
			// A failed read is not "no saved file": keep the current config.
			this.setError(
				err instanceof Error ? err.message : "Failed to load from Cognite."
			);
		}
	}
}
