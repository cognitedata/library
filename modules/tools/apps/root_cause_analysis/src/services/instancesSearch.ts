import type {
  CogniteClient,
  SearchRequestV3,
  SearchResponse,
} from '@cognite/sdk';

import { toDmsViewSource } from '@/services/views';
import { cdfTaskRunner } from '@/shared/utils/semaphore';

export type InstancesSearchOperator = 'AND' | 'OR';

export type InstancesSearchRequest = SearchRequestV3 & {
  operator?: InstancesSearchOperator;
};

export function searchInstances(
  sdk: CogniteClient,
  request: InstancesSearchRequest,
): Promise<SearchResponse> {
  return cdfTaskRunner.schedule(() =>
    sdk.instances.search({
      ...request,
      view: toDmsViewSource(request.view),
    } as SearchRequestV3),
  );
}
