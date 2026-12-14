import { blueprintAgentResourceUri } from "@/Blueprint/agent/host/blueprintHostConstants";
import {
  type BlueprintSummaryInput,
  buildBlueprintSummary,
} from "@/Blueprint/agent/host/buildBlueprintSummary";
import { createAgentResource, type createAgentServer } from "@cognite/app-sdk";

type BlueprintAgentResource = Parameters<typeof createAgentServer>[0]["resources"][number];

type BuildBlueprintAgentResourcesDeps = {
  getSummaryInput: () => BlueprintSummaryInput;
  /** The project the app runs in (its id names the resource); the current one by default. */
  project?: string;
};

export function buildBlueprintAgentResources(
  deps: BuildBlueprintAgentResourcesDeps
): BlueprintAgentResource[] {
  return [
    createAgentResource({
      uri: blueprintAgentResourceUri(deps.project),
      name: "Open blueprint summary",
      description:
        "JSON summary of the blueprint open in the app: name, sheet count, linked asset and time series counts, rule bundles and rule groups (exact names to pass to the blueprint actions), the latest rule evaluation summary, and the shapes the user has selected. Read it before answering questions about the open blueprint.",
      async read() {
        return [{ type: "json", data: buildBlueprintSummary(deps.getSummaryInput()) }];
      },
    }),
  ];
}
