
import type { CogniteClient } from '@cognite/sdk';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { DEFAULT_USER_ID } from '../constants';

import type * as CanvasUser from './canvas-user';

describe('resolveCanvasUserId', () => {
  let resolveCanvasUserId: typeof CanvasUser.resolveCanvasUserId;

  beforeEach(async () => {
    vi.resetModules();
    ({ resolveCanvasUserId } = await import('./canvas-user'));
  });
  it('prefers userIdentifier over email from profiles.me', async () => {
    const client = {
      profiles: {
        me: vi.fn().mockResolvedValue({
          email: 'user@example.com',
          displayName: 'User Name',
          userIdentifier: 'id-1',
        }),
      },
    } as unknown as CogniteClient;

    await expect(resolveCanvasUserId(client)).resolves.toBe('id-1');
  });

  it('falls back to displayName when userIdentifier is missing', async () => {
    const client = {
      profiles: {
        me: vi.fn().mockResolvedValue({
          email: null,
          displayName: 'Service Bot',
          userIdentifier: '',
        }),
      },
    } as unknown as CogniteClient;

    await expect(resolveCanvasUserId(client)).resolves.toBe('Service Bot');
  });

  it('falls back to email when userIdentifier and displayName are missing', async () => {
    const client = {
      profiles: {
        me: vi.fn().mockResolvedValue({
          email: 'svc@example.com',
          displayName: '',
          userIdentifier: '',
        }),
      },
    } as unknown as CogniteClient;

    await expect(resolveCanvasUserId(client)).resolves.toBe('svc@example.com');
  });

  it('calls profiles.me only once when resolved repeatedly', async () => {
    const me = vi.fn().mockResolvedValue({
      email: 'user@example.com',
      userIdentifier: 'id-1',
    });
    const client = { profiles: { me } } as unknown as CogniteClient;

    await expect(resolveCanvasUserId(client)).resolves.toBe('id-1');
    await expect(resolveCanvasUserId(client)).resolves.toBe('id-1');

    expect(me).toHaveBeenCalledTimes(1);
  });

  it('falls back to DEFAULT_USER_ID when profile call fails', async () => {
    const client = {
      profiles: {
        me: vi.fn().mockRejectedValue(new Error('Forbidden')),
      },
    } as unknown as CogniteClient;

    await expect(resolveCanvasUserId(client)).resolves.toBe(DEFAULT_USER_ID);
  });
});
