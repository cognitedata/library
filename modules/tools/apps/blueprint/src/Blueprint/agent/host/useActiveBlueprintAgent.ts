import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useHostAppApi } from "@/contexts/NavigationContext";
import { createLogger } from "@/utils/logger";
import { useEffect } from "react";

const log = createLogger("active-agent");

/**
 * Makes the blueprint agent the one Atlas selects in Fusion while the app is open, so Fusion's
 * own "Ask Atlas AI" opens on it too. The host keeps this in memory only, so it is set again for
 * every host connection. Nothing is set outside Fusion or while the agent is unavailable.
 */
export function useActiveBlueprintAgent(): void {
  const hostApi = useHostAppApi();
  const agentId = useBlueprintAgentId();

  useEffect(() => {
    if (!hostApi || !agentId) return;
    hostApi
      .setActiveAgent({ agentExternalId: agentId })
      .catch((error: unknown) => log.warn("Could not select the blueprint agent in Atlas", error));
  }, [hostApi, agentId]);
}
