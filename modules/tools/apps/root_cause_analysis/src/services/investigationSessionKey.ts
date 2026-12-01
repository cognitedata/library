/**
 * User-provided intake identity fields only.
 * Add new starting-point identity fields via {@link STARTING_POINT_IDENTITY_DEFS}.
 * Do not add display-only or enriched fields (name, description from search, etc.).
 */
export interface IntakeIdentity {
  assetSpace: string;
  assetExternalId: string;
  problemDescription: string;
  notificationSpace?: string;
  notificationExternalId?: string;
}

type StartingPointScalarDef = {
  readonly id: 'problemDescription';
  readonly kind: 'scalar';
  readonly identityKey: 'problemDescription';
};

type StartingPointInstanceRefDef = {
  readonly id: string;
  readonly kind: 'instanceRef';
  readonly spaceKey: keyof IntakeIdentity;
  readonly externalIdKey: keyof IntakeIdentity;
  readonly sessionSegmentId: string;
  readonly required?: boolean;
};

type StartingPointIdentityDef = StartingPointScalarDef | StartingPointInstanceRefDef;

const STARTING_POINT_IDENTITY_DEFS_CONST = [
  {
    id: 'problemDescription',
    kind: 'scalar',
    identityKey: 'problemDescription',
  },
  {
    id: 'asset',
    kind: 'instanceRef',
    spaceKey: 'assetSpace',
    externalIdKey: 'assetExternalId',
    sessionSegmentId: 'asset',
    required: true,
  },
  {
    id: 'notification',
    kind: 'instanceRef',
    spaceKey: 'notificationSpace',
    externalIdKey: 'notificationExternalId',
    sessionSegmentId: 'notification',
  },
] as const satisfies readonly StartingPointIdentityDef[];

export const STARTING_POINT_IDENTITY_DEFS: readonly StartingPointIdentityDef[] =
  STARTING_POINT_IDENTITY_DEFS_CONST;

type ScalarIdentityKeys = Extract<StartingPointIdentityDef, { kind: 'scalar' }>['identityKey'];
type InstanceRefSpaceKeys = Extract<
  StartingPointIdentityDef,
  { kind: 'instanceRef' }
>['spaceKey'];
type InstanceRefExternalIdKeys = Extract<
  StartingPointIdentityDef,
  { kind: 'instanceRef' }
>['externalIdKey'];

type AssertScalarKeysMatchIntakeIdentity = ScalarIdentityKeys extends keyof IntakeIdentity
  ? true
  : never;

type AssertInstanceRefKeysMatchIntakeIdentity =
  InstanceRefSpaceKeys extends keyof IntakeIdentity
    ? InstanceRefExternalIdKeys extends keyof IntakeIdentity
      ? true
      : never
    : never;

type _IdentityRegistrySyncCheck = [
  AssertScalarKeysMatchIntakeIdentity,
  AssertInstanceRefKeysMatchIntakeIdentity,
] extends [true, true]
  ? true
  : never;

const _identityRegistrySyncCheck = true satisfies _IdentityRegistrySyncCheck;
void _identityRegistrySyncCheck;

export function normalizeProblemDescription(text: string): string {
  return text.trim().replace(/\s+/g, ' ');
}

/** Stable short hash for canonical identity payloads (sync, test-friendly). */
export function hashCanonicalIdentity(canonical: Record<string, string>): string {
  const payload = JSON.stringify(canonical);
  let hash = 0;
  for (let i = 0; i < payload.length; i++) {
    hash = (hash << 5) - hash + payload.charCodeAt(i);
    hash |= 0;
  }
  return Math.abs(hash).toString(36);
}

export function canonicalizeIntakeIdentity(identity: IntakeIdentity): Record<string, string> {
  const entries: Array<[string, string]> = [];

  for (const def of STARTING_POINT_IDENTITY_DEFS) {
    if (def.kind === 'scalar') {
      const value = identity[def.identityKey];
      if (typeof value !== 'string') continue;
      const normalized =
        def.identityKey === 'problemDescription'
          ? normalizeProblemDescription(value)
          : value.trim();
      entries.push([def.identityKey, normalized]);
      continue;
    }

    const space = identity[def.spaceKey];
    const externalId = identity[def.externalIdKey];
    if (typeof space === 'string' && space.trim()) {
      entries.push([def.spaceKey, space.trim()]);
    }
    if (typeof externalId === 'string' && externalId.trim()) {
      entries.push([def.externalIdKey, externalId.trim()]);
    }
  }

  entries.sort(([left], [right]) => left.localeCompare(right));
  return Object.fromEntries(entries);
}

export function buildInvestigationSessionKey(identity: IntakeIdentity): string | null {
  const instanceRefDefs = STARTING_POINT_IDENTITY_DEFS.filter(
    (def): def is StartingPointInstanceRefDef => def.kind === 'instanceRef',
  );

  for (const def of instanceRefDefs) {
    if (!def.required) continue;
    const space = identity[def.spaceKey]?.trim();
    const externalId = identity[def.externalIdKey]?.trim();
    if (!space || !externalId) return null;
  }

  const segments = instanceRefDefs
    .map((def) => {
      const space = identity[def.spaceKey]?.trim();
      const externalId = identity[def.externalIdKey]?.trim();
      if (!space || !externalId) return null;
      return `${def.sessionSegmentId}:${space}:${externalId}`;
    })
    .filter((segment): segment is string => segment !== null)
    .sort();

  const canonical = canonicalizeIntakeIdentity(identity);
  const identityHash = hashCanonicalIdentity(canonical);
  return `${segments.join('|')}|id:${identityHash}`;
}
