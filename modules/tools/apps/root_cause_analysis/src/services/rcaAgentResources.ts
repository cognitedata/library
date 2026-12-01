import { createAgentResource } from '@cognite/app-sdk';

import { RCA_DRAFT_RESOURCE_URI } from '@/services/rcaAgentConstants';
import { buildRcaPaiaResourceText } from '@/services/rcaPaiaContext';
import { getRcaPaiaResourceContext } from '@/services/rcaPaiaResourceState';

export { RCA_AGENT_SERVER_URI, RCA_DRAFT_RESOURCE_URI } from '@/services/rcaAgentConstants';

type RcaAgentResourceDeps = {
  getContext: () => ReturnType<typeof getRcaPaiaResourceContext>;
  buildResourceText: (rcaText: string) => string;
};

const defaultDeps: RcaAgentResourceDeps = {
  getContext: getRcaPaiaResourceContext,
  buildResourceText: buildRcaPaiaResourceText,
};

export function buildRcaAgentResources(overrides?: Partial<RcaAgentResourceDeps>) {
  const { getContext, buildResourceText } = { ...defaultDeps, ...overrides };

  return [
    createAgentResource({
      uri: RCA_DRAFT_RESOURCE_URI,
      name: 'Current RCA draft',
      description:
        `Hosting-app resource at ${RCA_DRAFT_RESOURCE_URI}. ` +
        'Contains the full Root Cause Analysis draft for the investigation currently open in the RCA Troubleshooting app. ' +
        'Read this resource before answering questions about findings, root causes, recommendations, or ISO 14224 classifications.',
      async read() {
        const context = getContext();
        if (!context) {
          return [
            {
              type: 'text' as const,
              text: 'No RCA draft is currently available in the app.',
            },
          ];
        }

        return [
          {
            type: 'text' as const,
            text: buildResourceText(context.rcaText),
          },
        ];
      },
    }),
  ];
}
