import { getAppConfig } from "./load";
import type { LimitsSection } from "./types";

/** Returns the data-access limits from the installed Blueprint config node. */
export function getLimits(): LimitsSection {
  return getAppConfig().limits;
}
