import { describe, expect, it, afterEach } from 'vitest';

import {
  clearRcaPaiaResourceContext,
  getRcaPaiaResourceContext,
  resetRcaPaiaResourceContextForTests,
  setRcaPaiaResourceContext,
} from './rcaPaiaResourceState';

describe('rcaPaiaResourceState', () => {
  afterEach(() => {
    resetRcaPaiaResourceContextForTests();
  });

  it('stores and returns the current investigation RCA context', () => {
    setRcaPaiaResourceContext({
      sessionKey: 'session-1',
      rcaText: '# RCA draft',
    });

    expect(getRcaPaiaResourceContext()).toEqual({
      sessionKey: 'session-1',
      rcaText: '# RCA draft',
    });
  });

  it('trims whitespace from stored context', () => {
    setRcaPaiaResourceContext({
      sessionKey: '  session-1  ',
      rcaText: '  # Summary  ',
    });

    expect(getRcaPaiaResourceContext()).toEqual({
      sessionKey: 'session-1',
      rcaText: '# Summary',
    });
  });

  it('clears stored context', () => {
    setRcaPaiaResourceContext({ sessionKey: 'session-1', rcaText: 'report' });
    clearRcaPaiaResourceContext();
    expect(getRcaPaiaResourceContext()).toBeNull();
  });

  it('throws when session key or report text is missing', () => {
    expect(() =>
      setRcaPaiaResourceContext({ sessionKey: '', rcaText: 'report' }),
    ).toThrow(/session/i);
    expect(() =>
      setRcaPaiaResourceContext({ sessionKey: 'session-1', rcaText: '   ' }),
    ).toThrow(/report/i);
  });
});
