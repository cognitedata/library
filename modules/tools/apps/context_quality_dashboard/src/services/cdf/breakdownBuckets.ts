import { computeValuePercent } from '../../domain/metricMath';
import type { ConfiguredBreakdownBucketDto } from '../../types';

/** A bucket the run wrote, added up over the facilities and the batches of a facility that are in the slice. */
export type BucketSum = {
  /** `v:<value>` for a text value, `r:<index>` for a range, `s:notset` for the instances without a value. */
  id: string;
  label: string;
  total: number;
  linked: number;
  /** The `top` the rows of a text value carry. */
  top: number | null;
};

const DEFAULT_TOP = 20;
const OTHER_LABEL = 'Other';
const NOT_SET_ID = 's:notset';
const NOT_SET_LABEL = '(not set)';
const OTHER_ID = 's:other';

/**
 * The buckets of one breakdown in the order they are shown: ranges from low to high, the `top` biggest text values by
 * the totals of the slice, then "Other" for the rest, then the instances without a value. The batches of a facility are
 * added up by identity first, so the biggest values are those of the whole slice. A real value that reads like "Other" or
 * "(not set)" keeps its own bucket and is labelled so that it cannot be mistaken for the group.
 */
export function arrangeBuckets(sums: readonly BucketSum[]): ConfiguredBreakdownBucketDto[] {
  const ranges = sums.filter((sum) => sum.id.startsWith('r:')).sort((left, right) => left.id.localeCompare(right.id));
  const text = sums
    .filter((sum) => sum.id.startsWith('v:'))
    .sort((left, right) => right.total - left.total || left.label.localeCompare(right.label));
  const top = Math.max(0, ...text.map((sum) => sum.top ?? 0)) || DEFAULT_TOP;
  const kept = text.slice(0, top);
  const rest = text.slice(top);
  const other: BucketSum[] =
    rest.length === 0
      ? []
      : [
          {
            id: OTHER_ID,
            label: OTHER_LABEL,
            total: rest.reduce((total, sum) => total + sum.total, 0),
            linked: rest.reduce((linked, sum) => linked + sum.linked, 0),
            top: null,
          },
        ];
  const notSet = sums.filter((sum) => sum.id === NOT_SET_ID).map((sum) => ({ ...sum, label: NOT_SET_LABEL }));
  const synthetic = new Set([...other, ...notSet].map((sum) => sum.label));
  const real = [...ranges, ...kept].map((sum) => (synthetic.has(sum.label) ? { ...sum, label: `${sum.label} (value)` } : sum));
  return [...real, ...other, ...notSet].map((sum) => ({
    id: sum.id,
    label: sum.label,
    totalCount: sum.total,
    linkedCount: sum.linked,
    coveragePercent: computeValuePercent(sum.linked, sum.total),
  }));
}
