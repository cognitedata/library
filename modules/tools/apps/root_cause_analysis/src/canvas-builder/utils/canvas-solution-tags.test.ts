import type { CogniteClient } from '@cognite/sdk';
import { describe, expect, it, vi } from 'vitest';

import {
  RCA_SOLUTION_TAG,
  ensureRcaSolutionTag,
  rcaSolutionTagInstanceRef,
  readSolutionTagsFromRootProperties,
  SOLUTION_TAG_VIEW,
} from './canvas-solution-tags';

describe(rcaSolutionTagInstanceRef.name, () => {
  it('returns the stable RCA tag ref', () => {
    expect(rcaSolutionTagInstanceRef()).toEqual({
      externalId: 'rca-troubleshooting-rca',
      space: 'SolutionTagsInstanceSpace',
    });
  });
});

describe(ensureRcaSolutionTag.name, () => {
  it('upserts the CogniteSolutionTag node with display name RCA', async () => {
    const mockUpsert = vi.fn().mockResolvedValue({});
    const client = {
      instances: { upsert: mockUpsert },
    } as unknown as CogniteClient;

    await ensureRcaSolutionTag(client);

    expect(mockUpsert).toHaveBeenCalledOnce();
    const { items } = mockUpsert.mock.calls[0][0] as {
      items: Array<{
        space: string;
        externalId: string;
        sources: Array<{
          source: { externalId: string; space: string; version: string };
          properties: { name: string };
        }>;
      }>;
    };
    expect(items[0]?.space).toBe(RCA_SOLUTION_TAG.instanceSpace);
    expect(items[0]?.externalId).toBe(RCA_SOLUTION_TAG.externalId);
    expect(items[0]?.sources[0]?.source).toEqual({
      type: 'view',
      space: SOLUTION_TAG_VIEW.space,
      externalId: SOLUTION_TAG_VIEW.externalId,
      version: SOLUTION_TAG_VIEW.version,
    });
    expect(items[0]?.sources[0]?.properties).toEqual({ name: 'RCA' });
  });
});

describe(readSolutionTagsFromRootProperties.name, () => {
  it('parses solutionTags refs from canvas root properties', () => {
    expect(
      readSolutionTagsFromRootProperties({
        solutionTags: [
          { space: 'SolutionTagsInstanceSpace', externalId: 'rca-troubleshooting-rca' },
        ],
      }),
    ).toEqual([
      { space: 'SolutionTagsInstanceSpace', externalId: 'rca-troubleshooting-rca' },
    ]);
  });

  it('returns undefined when solutionTags is missing or empty', () => {
    expect(readSolutionTagsFromRootProperties({})).toBeUndefined();
    expect(readSolutionTagsFromRootProperties({ solutionTags: [] })).toBeUndefined();
  });
});
