import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useHostAppApi } from "@/contexts/NavigationContext";
import { createLogger } from "@/utils/logger";
import { Button, Tooltip } from "@cognite/cogs.js";
import { IconSparkles } from "@tabler/icons-react";

const log = createLogger("open-atlas");

const OPEN_ATLAS_LABEL = "Open the Atlas AI assistant";

/** Opens Fusion's Atlas sidebar with the blueprint agent selected; renders nothing outside Fusion or while the agent is unavailable. */
export function OpenAtlasButton() {
  const hostApi = useHostAppApi();
  const agentId = useBlueprintAgentId();
  if (!hostApi || !agentId) return null;

  const openAtlas = () => {
    // Select the agent first so Atlas opens on it even if it last showed another one. A host
    // without setActiveAgent still opens the sidebar.
    hostApi
      .setActiveAgent({ agentExternalId: agentId })
      .catch((error: unknown) => log.warn("Could not select the blueprint agent in Atlas", error))
      .then(() => hostApi.sendAgentLayoutMode({ mode: "sidebar", agentExternalId: agentId }))
      .catch((error: unknown) => log.warn("Could not open the Atlas sidebar", error));
  };

  return (
    <Tooltip content={OPEN_ATLAS_LABEL}>
      <Button
        type="secondary"
        icon={<IconSparkles size={16} aria-hidden />}
        aria-label={OPEN_ATLAS_LABEL}
        onClick={openAtlas}
      >
        Atlas
      </Button>
    </Tooltip>
  );
}
