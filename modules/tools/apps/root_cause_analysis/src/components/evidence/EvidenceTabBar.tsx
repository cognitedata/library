import {
  Tabs,
  TabsLabel,
  TabsList,
  TabsTrigger,
} from '@cognite/aura/components/tabs';

import { resolveEvidenceTabUi } from '@/components/evidence/evidenceTabUi';
import type { EvidenceTab } from '@/components/evidence/EvidenceWorkbench';
import { cn } from '@/lib/utils';
import {
  DATA_RETRIEVAL_TAB_KINDS,
  parsedEvidenceCountForTab,
  type ParsedEvidence,
} from '@/services/dataRetrievalTypes';

export interface EvidenceTabBarProps {
  activeTab: EvidenceTab;
  onActiveTabChange: (tab: EvidenceTab) => void;
  evidence: ParsedEvidence;
  className?: string;
}

export function EvidenceTabBar({
  activeTab,
  onActiveTabChange,
  evidence,
  className,
}: EvidenceTabBarProps) {
  return (
    <div
      className={cn(
        'flex flex-wrap items-center justify-between gap-3 border-b border-border px-4 py-3',
        className,
      )}
    >
      <Tabs
        value={activeTab}
        onValueChange={(value) => {
          if (typeof value === 'string') {
            onActiveTabChange(value as EvidenceTab);
          }
        }}
      >
        <TabsList data-testid="evidence-tab-bar" size="default">
          {DATA_RETRIEVAL_TAB_KINDS.map((tabId) => {
            const { label, icon: Icon } = resolveEvidenceTabUi(tabId);
            const count = parsedEvidenceCountForTab(tabId, evidence);
            return (
              <TabsTrigger
                key={tabId}
                value={tabId}
                badge={count}
              >
                <Icon className="size-4 shrink-0" aria-hidden />
                <TabsLabel>{label}</TabsLabel>
              </TabsTrigger>
            );
          })}
        </TabsList>
      </Tabs>
    </div>
  );
}
