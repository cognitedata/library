import { describe, expect, it } from 'vitest';

import { parseJsonFromAgentResponse, toError } from '@/utils/agentResponse';

describe(parseJsonFromAgentResponse.name, () => {
  it('parses JSON embedded in agent text', () => {
    const result = parseJsonFromAgentResponse<{ files: string[] }>(
      'Here is the result:\n{"files":["file-1"]}\nDone.',
    );

    expect(result).toEqual({ files: ['file-1'] });
  });

  it('parses plain JSON payloads', () => {
    expect(parseJsonFromAgentResponse<number[]>(' [1, 2] ')).toEqual([1, 2]);
  });
});

describe(toError.name, () => {
  it('returns Error instances unchanged', () => {
    const error = new Error('boom');
    expect(toError(error)).toBe(error);
  });

  it('wraps non-error values', () => {
    expect(toError('network down').message).toBe('network down');
  });
});
