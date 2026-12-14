import type { AppJsonLoadResult } from "@/Blueprint/service/app-settings.service";

export interface IAppSettingsService {
  load(project?: string): Promise<AppJsonLoadResult>;
}
