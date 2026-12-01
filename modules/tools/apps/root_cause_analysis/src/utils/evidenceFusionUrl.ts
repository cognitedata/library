import type { RelatedAssetInstanceType } from '@/services/cdfViews';
import {
  FILE_VIEW,
  NOTIFICATION_VIEW,
  TIMESERIES_VIEW,
  WORK_ORDER_VIEW,
  getRelatedAssetView,
} from '@/services/cdfViews';
import type { EvidencePreviewTarget } from '@/services/dataRetrievalTypes';
import type { ViewRef } from '@/services/views';
import {
  type DmsFusionLinkConfig,
  generateDmsFileFusionUrl,
  generateDmsInstanceFusionUrl,
} from '@/utils/fusionUrl';

const RELATED_ASSET_FUSION_LINK: Record<RelatedAssetInstanceType, DmsFusionLinkConfig> = {
  asset: {
    template: 'DMSGenericView',
    hashStyle: 'genericView',
  },
  equipment: {
    template: 'DMSGenericView',
    hashStyle: 'genericView',
  },
};

/** CogniteNotification uses generic-view Fusion URLs (no `/notification/` path segment). */
const NOTIFICATION_FUSION_LINK: DmsFusionLinkConfig = {
  template: 'DMSGenericView',
  hashStyle: 'genericView',
};

/** Work orders — same generic-view Fusion URL shape as notifications until verified otherwise. */
const WORK_ORDER_FUSION_LINK: DmsFusionLinkConfig = {
  template: 'DMSGenericView',
  hashStyle: 'genericView',
};

const TIMESERIES_FUSION_LINK: DmsFusionLinkConfig = {
  template: 'DMSGenericView',
  hashStyle: 'genericView',
};

function fusionUrlForView(
  view: ViewRef,
  linkConfig: DmsFusionLinkConfig,
  externalId: string,
  instanceSpace: string,
): string | null {
  return generateDmsInstanceFusionUrl(externalId, instanceSpace, view, linkConfig);
}

export function getEvidencePreviewFusionUrl(preview: EvidencePreviewTarget): string | null {
  const { externalId, space } = preview.ref;
  if (!externalId || !space) {
    return null;
  }

  if (preview.kind === 'file') {
    return generateDmsFileFusionUrl(
      externalId,
      space,
      FILE_VIEW.space,
      FILE_VIEW.version,
      FILE_VIEW.externalId,
    );
  }

  if (preview.kind === 'relatedAsset') {
    return fusionUrlForView(
      getRelatedAssetView(preview.ref.type),
      RELATED_ASSET_FUSION_LINK[preview.ref.type],
      externalId,
      space,
    );
  }

  if (preview.kind === 'notification') {
    return fusionUrlForView(NOTIFICATION_VIEW, NOTIFICATION_FUSION_LINK, externalId, space);
  }

  if (preview.kind === 'workOrder') {
    return fusionUrlForView(WORK_ORDER_VIEW, WORK_ORDER_FUSION_LINK, externalId, space);
  }

  if (preview.kind === 'timeSeries') {
    return fusionUrlForView(TIMESERIES_VIEW, TIMESERIES_FUSION_LINK, externalId, space);
  }

  return null;
}
