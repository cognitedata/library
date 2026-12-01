import {
  IconBell,
  IconChartLine,
  IconClipboardList,
  IconFile,
  IconTool,
} from '@tabler/icons-react';
import type { ComponentType } from 'react';

import {
  getEvidenceTabMeta,
  type DataRetrievalTabKind,
  type EvidenceTabIconKey,
} from '@/services/dataRetrievalTypes';

const TAB_ICONS = {
  file: IconFile,
  chart: IconChartLine,
  clipboard: IconClipboardList,
  bell: IconBell,
  tool: IconTool,
} as const satisfies Record<EvidenceTabIconKey, ComponentType<{ className?: string }>>;

export interface ResolvedEvidenceTabUi {
  label: string;
  emptyLabel: string;
  icon: ComponentType<{ className?: string }>;
}

export function resolveEvidenceTabIcon(
  iconKey: EvidenceTabIconKey,
): ComponentType<{ className?: string }> {
  return TAB_ICONS[iconKey];
}

/** Registry tab strings + React icon for a tab kind. */
export function resolveEvidenceTabUi(tab: DataRetrievalTabKind): ResolvedEvidenceTabUi {
  const meta = getEvidenceTabMeta(tab);
  return {
    ...meta,
    icon: resolveEvidenceTabIcon(meta.icon),
  };
}
