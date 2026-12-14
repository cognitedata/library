/** Types for app-identity.mjs (the parity test in src/config reads it). */
export type AppIdentity = { name: string; externalId: string; description: string };

export declare const DEFAULT_APP_IDENTITY: Readonly<AppIdentity>;

export declare function appIdentity(
  appJson: {
    name?: unknown;
    externalId?: unknown;
    description?: unknown;
    projectOverrides?: unknown;
  },
  project: string | undefined
): AppIdentity;

export declare function appJsonForProject<T extends Record<string, unknown>>(
  appJson: T,
  project: string
): T;
