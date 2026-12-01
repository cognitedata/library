export type Page =
  | 'landing'
  | 'incident'
  | 'equipment-overview'
  | 'data-retrieval'
  | 'analysis-rca'
  | 'report-generation';

export type WorkflowType = 'investigation' | null;

export type { AssetSummary } from '@/types/asset';
