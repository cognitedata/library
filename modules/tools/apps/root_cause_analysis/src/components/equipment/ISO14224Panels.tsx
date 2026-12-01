import {
  IconAlertTriangle,
  IconEye,
  IconGridDots,
  IconShieldCheck,
  IconTag,
} from '@tabler/icons-react';
import { useMemo, useState } from 'react';

import {
  DETECTION_METHODS,
  type ISOEquipmentProfile,
  type ISOFailureMode,
  SEVERITY_CLASSES,
  getEquipmentProfile,
} from '@/data/iso14224Reference';
import { cn } from '@/lib/utils';

interface ISO14224PanelsProps {
  isoClassHint: string | undefined;
}

export function ISO14224Panels({ isoClassHint }: ISO14224PanelsProps) {
  const profile = useMemo(() => getEquipmentProfile(isoClassHint), [isoClassHint]);

  return (
    <div className="space-y-5">
      <EquipmentClassPanel profile={profile} isoClassHint={isoClassHint} />
      <FailureModesPanel profile={profile} />
      <FailureModeMatrixPanel profile={profile} />
      <ReferenceAnnexPanels />
    </div>
  );
}

function EquipmentClassPanel({
  profile,
  isoClassHint,
}: {
  profile: ISOEquipmentProfile | null;
  isoClassHint: string | undefined;
}) {
  return (
    <section className="rounded-lg border border-border bg-background p-5">
      <h2 className="mb-3 flex items-center gap-2 text-xl font-semibold text-foreground">
        <IconTag className="h-4 w-4 text-muted-foreground" aria-hidden />
        ISO 14224 equipment class
      </h2>
      <div className="flex flex-wrap items-start gap-3">
        <div className="inline-flex shrink-0 items-center gap-2 rounded-lg border border-blue-200 bg-blue-50 px-3 py-2 text-xs font-semibold text-blue-600">
          {profile?.classLabel ?? isoClassHint ?? '—'}
        </div>
        <div className="min-w-0 flex-1">
          <p className="text-xs leading-relaxed text-muted-foreground">
            {profile?.taxonomyLevel ??
              'ISO 14224:2016 — Equipment classification unavailable.'}
          </p>
          {profile && (
            <p className="mt-1 text-xs italic text-muted-foreground/70">{profile.isoTableRef}</p>
          )}
        </div>
      </div>
    </section>
  );
}

function FailureModesPanel({ profile }: { profile: ISOEquipmentProfile | null }) {
  return (
    <section className="rounded-lg border border-border bg-background p-5">
      <h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
        <IconAlertTriangle className="h-4 w-4 text-muted-foreground" aria-hidden />
        Common failure modes
      </h2>
      <p className="mb-4 text-xs text-muted-foreground">
        {profile
          ? `Dominant failure modes for ${profile.classLabel} per ${profile.isoTableRef}`
          : 'No equipment-class-specific failure mode data available.'}
      </p>
      {profile ? (
        <FailureModeTable modes={profile.failureModes} />
      ) : (
        <p className="text-xs italic text-muted-foreground">
          Equipment class not recognised — unable to display failure modes.
        </p>
      )}
    </section>
  );
}

function FailureModeMatrixPanel({ profile }: { profile: ISOEquipmentProfile | null }) {
  return (
    <section className="rounded-lg border border-border bg-background p-5">
      <h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
        <IconGridDots className="h-4 w-4 text-muted-foreground" aria-hidden />
        Failure mode–mechanism matrix
      </h2>
      <p className="mb-4 text-xs text-muted-foreground">
        {profile
          ? `Which mechanisms drive each failure mode for ${profile.classLabel}`
          : 'No matrix data available.'}
      </p>
      {profile ? (
        <FailureModeMatrix profile={profile} />
      ) : (
        <p className="text-xs italic text-muted-foreground">
          Equipment class not recognised — unable to display failure mode–mechanism matrix.
        </p>
      )}
    </section>
  );
}

function FailureModeTable({ modes }: { modes: ISOFailureMode[] }) {
  const [expandedCode, setExpandedCode] = useState<string | null>(null);

  return (
    <div className="overflow-hidden rounded-lg border border-border">
      <table className="w-full border-separate border-spacing-0 text-xs">
        <thead>
          <tr className="bg-muted/40">
            <th className="px-4 py-2.5 text-left font-semibold text-muted-foreground">Code</th>
            <th className="px-4 py-2.5 text-left font-semibold text-muted-foreground">Mode</th>
            <th className="hidden px-4 py-2.5 text-left font-semibold text-muted-foreground sm:table-cell">
              Frequency
            </th>
          </tr>
        </thead>
        <tbody>
          {modes.map((fm, index) => {
            const isExpanded = expandedCode === fm.code;
            const midpoint = (fm.frequencyRange[0] + fm.frequencyRange[1]) / 2;

            return (
              <tr
                key={fm.code}
                className={cn(
                  'cursor-pointer transition-colors hover:bg-muted/30',
                  index % 2 === 0 ? 'bg-background' : 'bg-muted/15',
                )}
                onClick={() => setExpandedCode(isExpanded ? null : fm.code)}
              >
                <td className="px-4 py-2.5 align-top">
                  <span className="inline-flex items-center rounded border border-blue-200 bg-blue-50 px-2 py-0.5 font-mono text-xs font-semibold text-blue-600">
                    {fm.abbreviation}
                  </span>
                </td>
                <td className="px-4 py-2.5 align-top">
                  <span className="font-medium text-foreground">{fm.name}</span>
                  {isExpanded && (
                    <p className="mt-1.5 text-xs leading-relaxed text-muted-foreground">
                      {fm.description}
                    </p>
                  )}
                </td>
                <td className="hidden px-4 py-2.5 align-top sm:table-cell">
                  <div className="flex items-center gap-2">
                    <div className="h-2 flex-1 overflow-hidden rounded-full bg-muted/50">
                      <div
                        className="h-full rounded-full bg-blue-500/60"
                        style={{ width: `${Math.min(midpoint * 2.5, 100)}%` }}
                      />
                    </div>
                    <span className="w-[52px] shrink-0 text-right text-xs tabular-nums text-muted-foreground">
                      {fm.frequencyRange[0]}–{fm.frequencyRange[1]}%
                    </span>
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function FailureModeMatrix({ profile }: { profile: ISOEquipmentProfile }) {
  const { failureModes, failureMechanisms } = profile;

  if (failureModes.length === 0 || failureMechanisms.length === 0) {
    return <p className="text-xs italic text-muted-foreground">No mechanism mapping available.</p>;
  }

  return (
    <div className="overflow-hidden rounded-lg border border-border">
      <div className="overflow-x-auto">
        <table className="w-full border-separate border-spacing-0 text-xs">
          <thead>
            <tr className="bg-muted/40">
              <th className="sticky left-0 z-10 min-w-[200px] border-r border-border/50 bg-muted/40 px-4 py-2.5 text-left font-semibold text-muted-foreground">
                Mechanism
              </th>
              {failureModes.map((fm) => (
                <th
                  key={fm.code}
                  className="min-w-[56px] px-2 py-2.5 text-center font-semibold text-muted-foreground"
                  title={fm.name}
                >
                  <span className="text-xs">{fm.abbreviation}</span>
                </th>
              ))}
              <th className="min-w-[48px] border-l border-border/50 px-3 py-2.5 text-center font-semibold text-muted-foreground">
                <span className="text-xs">Hits</span>
              </th>
            </tr>
          </thead>
          <tbody>
            {failureMechanisms.map((mech, index) => {
              const modeSet = new Set(mech.applicableModes);
              const matchCount = failureModes.filter((fm) => modeSet.has(fm.code)).length;

              return (
                <tr
                  key={mech.code}
                  className={cn(
                    'transition-colors hover:bg-muted/20',
                    index % 2 === 0 ? 'bg-background' : 'bg-muted/15',
                  )}
                >
                  <td className="sticky left-0 z-10 border-r border-border/50 bg-inherit px-4 py-2.5 font-medium text-foreground">
                    <span className="mr-2 font-mono text-xs text-muted-foreground">
                      {mech.abbreviation}
                    </span>
                    {mech.name}
                  </td>
                  {failureModes.map((fm) => (
                    <td key={fm.code} className="px-2 py-2.5 text-center">
                      {modeSet.has(fm.code) ? (
                        <span
                          className="inline-block h-4 w-4 rounded bg-blue-500/70"
                          title={`${mech.name} → ${fm.name}`}
                        />
                      ) : (
                        <span className="inline-block h-4 w-4 rounded bg-muted/15" />
                      )}
                    </td>
                  ))}
                  <td className="border-l border-border/50 px-3 py-2.5 text-center">
                    <span className="text-xs font-medium tabular-nums text-muted-foreground">
                      {matchCount}/{failureModes.length}
                    </span>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function ReferenceAnnexPanels() {
  return (
    <div className="space-y-3 border-t border-border/60 pt-2">
      <p className="text-xs font-medium text-muted-foreground">
        Standard reference tables (all equipment classes)
      </p>
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <section className="rounded-lg border border-border/50 bg-muted/10 p-5">
          <h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
            <IconEye className="h-4 w-4 text-muted-foreground" aria-hidden />
            Detection methods (ISO 14224 Annex A.2)
          </h2>
          <p className="mb-4 text-xs leading-relaxed text-muted-foreground">
            Bundled ISO 14224:2016 reference. The app does not assign or store a detection method for
            this investigation.
          </p>
          <div className="overflow-hidden rounded-lg border border-border/50 bg-background/60">
            <table className="w-full text-xs">
              <thead>
                <tr className="bg-muted/40">
                  <th className="w-[60px] px-3 py-2 text-left font-semibold text-muted-foreground">
                    Code
                  </th>
                  <th className="px-3 py-2 text-left font-semibold text-muted-foreground">Method</th>
                </tr>
              </thead>
              <tbody>
                {DETECTION_METHODS.map((dm, index) => (
                  <tr key={dm.code} className={index % 2 === 0 ? 'bg-background' : 'bg-muted/10'}>
                    <td className="px-3 py-2 align-top">
                      <span className="inline-flex min-w-[48px] items-center justify-center whitespace-nowrap rounded-md border border-sky-500/20 bg-sky-500/10 px-2 py-1 font-mono text-xs font-semibold text-sky-600">
                        {dm.code}
                      </span>
                    </td>
                    <td className="px-3 py-2">
                      <span className="font-medium text-foreground">{dm.method}</span>
                      <p className="mt-0.5 text-xs leading-snug text-muted-foreground">
                        {dm.description}
                      </p>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="rounded-lg border border-border/50 bg-muted/10 p-5">
          <h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
            <IconShieldCheck className="h-4 w-4 text-muted-foreground" aria-hidden />
            Severity classes (ISO 14224 Annex A.1)
          </h2>
          <p className="mb-4 text-xs leading-relaxed text-muted-foreground">
            Bundled ISO 14224:2016 reference. The app does not assign or store a severity
            classification for this investigation.
          </p>
          <div className="space-y-4">
            {SEVERITY_CLASSES.map((severity) => {
              const colorMap: Record<string, { badge: string; accent: string }> = {
                CR: {
                  badge: 'text-red-600 bg-red-500/10 border-red-500/25',
                  accent: 'border-l-red-500/50',
                },
                DG: {
                  badge: 'text-amber-600 bg-amber-500/10 border-amber-500/25',
                  accent: 'border-l-amber-500/50',
                },
                IN: {
                  badge: 'text-sky-600 bg-sky-500/10 border-sky-500/25',
                  accent: 'border-l-sky-500/50',
                },
              };
              const colors = colorMap[severity.code];

              return (
                <div
                  key={severity.code}
                  className={cn(
                    'rounded-lg border border-border/50 border-l-[3px] p-3',
                    colors?.accent ?? 'border-l-muted-foreground/30',
                  )}
                >
                  <span
                    className={cn(
                      'inline-flex items-center rounded border px-2 py-0.5 text-xs font-semibold',
                      colors?.badge ?? 'border-muted-foreground/25 bg-muted/10 text-muted-foreground',
                    )}
                  >
                    {severity.code} — {severity.label}
                  </span>
                  <p className="mt-2 text-xs leading-relaxed text-muted-foreground">
                    {severity.description}
                  </p>
                  <div className="mt-2 flex flex-wrap gap-1.5">
                    {severity.examples.map((example) => (
                      <span
                        key={example}
                        className="rounded-full bg-muted/50 px-2 py-0.5 text-xs text-muted-foreground"
                      >
                        {example}
                      </span>
                    ))}
                  </div>
                </div>
              );
            })}
          </div>
        </section>
      </div>
    </div>
  );
}
