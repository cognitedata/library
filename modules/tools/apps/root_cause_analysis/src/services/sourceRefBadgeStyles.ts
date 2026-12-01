import {
  IconAlertTriangle,
  IconBell,
  IconChartLine,
  IconClipboardList,
  IconFile,
  IconTool,
} from '@tabler/icons-react';
import type { ComponentType } from 'react';

import type { CdfSourceRefType, DataRetrievalTabKind } from '@/services/dataRetrievalTypes';
import { getRefResourceDefByTabKind } from '@/services/dataRetrievalTypes';

export interface SourceRefBadgeStyle {
  icon: ComponentType<{ className?: string }>;
  label: string;
  classes: string;
  iconClassName: string;
}

/** Badge styling for CDF source-ref chips and intake selection chips. */
export type EntityBadgeVariant = CdfSourceRefType | 'incident';

export const SOURCE_REF_BADGE_STYLES: Record<EntityBadgeVariant, SourceRefBadgeStyle> = {
  timeseries: {
    icon: IconChartLine,
    label: 'Time Series',
    classes:
      'bg-blue-50 dark:bg-blue-900/20 border-blue-200 dark:border-blue-800 text-blue-700 dark:text-blue-300 hover:bg-blue-100 dark:hover:bg-blue-900/40',
    iconClassName: 'text-blue-700 dark:text-blue-300',
  },
  file: {
    icon: IconFile,
    label: 'File',
    classes:
      'bg-emerald-50 dark:bg-emerald-900/20 border-emerald-200 dark:border-emerald-800 text-emerald-700 dark:text-emerald-300 hover:bg-emerald-100 dark:hover:bg-emerald-900/40',
    iconClassName: 'text-emerald-700 dark:text-emerald-300',
  },
  workorder: {
    icon: IconClipboardList,
    label: 'Work Order',
    classes:
      'bg-amber-50 dark:bg-amber-900/20 border-amber-200 dark:border-amber-800 text-amber-700 dark:text-amber-300 hover:bg-amber-100 dark:hover:bg-amber-900/40',
    iconClassName: 'text-amber-700 dark:text-amber-300',
  },
  notification: {
    icon: IconBell,
    label: 'Notification',
    classes:
      'bg-violet-50 dark:bg-violet-900/20 border-violet-200 dark:border-violet-800 text-violet-700 dark:text-violet-300 hover:bg-violet-100 dark:hover:bg-violet-900/40',
    iconClassName: 'text-violet-700 dark:text-violet-300',
  },
  asset: {
    icon: IconTool,
    label: 'Asset',
    classes:
      'bg-slate-50 dark:bg-slate-900/20 border-slate-200 dark:border-slate-700 text-slate-700 dark:text-slate-300 hover:bg-slate-100 dark:hover:bg-slate-900/40',
    iconClassName: 'text-slate-700 dark:text-slate-300',
  },
  equipment: {
    icon: IconTool,
    label: 'Equipment',
    classes:
      'bg-slate-50 dark:bg-slate-900/20 border-slate-200 dark:border-slate-700 text-slate-700 dark:text-slate-300 hover:bg-slate-100 dark:hover:bg-slate-900/40',
    iconClassName: 'text-slate-700 dark:text-slate-300',
  },
  incident: {
    icon: IconAlertTriangle,
    label: 'Incident',
    classes:
      'bg-rose-50 dark:bg-rose-900/20 border-rose-200 dark:border-rose-800 text-rose-700 dark:text-rose-300 hover:bg-rose-100 dark:hover:bg-rose-900/40',
    iconClassName: 'text-rose-700 dark:text-rose-300',
  },
};

export function getSourceRefBadgeClasses(type: EntityBadgeVariant): string {
  return SOURCE_REF_BADGE_STYLES[type].classes;
}

export function getSourceRefBadgeIconClassName(type: EntityBadgeVariant): string {
  return SOURCE_REF_BADGE_STYLES[type].iconClassName;
}

export function evidenceTabToSourceRefType(tab: DataRetrievalTabKind): CdfSourceRefType {
  if (tab === 'assets') {
    return 'asset';
  }

  const def = getRefResourceDefByTabKind(tab);
  if (!def) {
    throw new Error(`Unknown evidence tab: ${tab}`);
  }

  return def.cdfSourceRefType;
}
