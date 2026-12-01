/**
 * ISO 14224 cause map — five fixed sections, concurrent loading affordances.
 */

import { IconCheck, IconDots, IconX } from '@tabler/icons-react';
import { useCallback, useEffect, useRef, useState } from 'react';

import { AgentResolvingLoaderCompact } from '@/components/rca/AgentResolvingLoader';
import { cn } from '@/lib/utils';
import type { CauseMapLevel } from '@/stores/causeMapStore';

const SECTION_TITLES = [
  'Equipment Class',
  'Failure Mode',
  'Failure Mechanism',
  'Root Cause Category',
  'Root Cause',
] as const;

type CardStatus = 'idle' | 'evaluating' | 'approved' | 'rejected';

interface AnimatedItem {
  key: string;
  label: string;
  status: CardStatus;
  relevant: boolean;
  reason: string;
}

function RejectedItemsList({ level }: { level: CauseMapLevel }) {
  const rejected = level.evaluations.filter((e) => !e.relevant);
  if (rejected.length === 0) return null;
  return (
    <div className="space-y-1.5 mt-2">
      {rejected.map((e) => (
        <div
          key={e.key}
          className="rounded-md border border-red-500/15 bg-red-500/[0.03] px-2.5 py-1.5 flex items-start gap-2"
        >
          <IconX className="w-3.5 h-3.5 text-muted-foreground/45 shrink-0 mt-0.5" />
          <div className="min-w-0 flex-1">
            <span className="text-xs text-muted-foreground line-through">
              {e.label}
            </span>
            {e.reason && (
              <p className="text-xs text-muted-foreground/60 leading-snug mt-0.5">
                {e.reason.length > 160
                  ? `${e.reason.slice(0, 157).trim()}…`
                  : e.reason}
              </p>
            )}
          </div>
        </div>
      ))}
    </div>
  );
}

function SectionMenu({
  showRejected,
  onToggleRejected,
}: {
  showRejected: boolean;
  onToggleRejected: () => void;
}) {
  const [open, setOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const handleClick = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener('mousedown', handleClick);
    return () => document.removeEventListener('mousedown', handleClick);
  }, [open]);

  return (
    <div className="relative" ref={menuRef}>
      <button
        type="button"
        onClick={() => setOpen((p) => !p)}
        className="p-0.5 rounded hover:bg-muted/60 text-muted-foreground/50 hover:text-muted-foreground transition-colors cursor-pointer"
      >
        <IconDots className="w-3.5 h-3.5" />
      </button>
      {open && (
        <div className="absolute right-0 top-full mt-1 z-20 bg-background border border-border rounded-md shadow-lg py-1 min-w-[120px]">
          <button
            type="button"
            className="w-full text-left px-3 py-1.5 text-xs text-foreground hover:bg-muted/40 transition-colors"
            onClick={() => {
              onToggleRejected();
              setOpen(false);
            }}
          >
            {showRejected ? 'Hide rejected' : 'View all'}
          </button>
        </div>
      )}
    </div>
  );
}

function SimpleChosen({
  evaluation,
}: {
  evaluation: CauseMapLevel['evaluations'][0];
}) {
  const reason = (evaluation.reason ?? '').trim();
  const sub = reason.length > 220 ? `${reason.slice(0, 217).trim()}…` : reason;

  return (
    <div className="flex items-start gap-2.5 rounded-lg border border-emerald-500/30 bg-background px-3.5 py-3">
      <IconCheck
        className="w-4 h-4 text-emerald-500 shrink-0 mt-0.5"
        strokeWidth={2.5}
      />
      <div className="min-w-0 flex-1">
        <span className="text-sm font-medium text-foreground leading-snug">
          {evaluation.label}
        </span>
        {sub && (
          <p className="text-xs text-muted-foreground leading-snug mt-0.5">
            {sub}
          </p>
        )}
      </div>
    </div>
  );
}

function SectionSkeleton({ index }: { index: number }) {
  return (
    <div
      className={cn('h-3 rounded-full bg-muted/15', 'cause-map-slot-loading')}
      style={{ animationDelay: `${index * 0.22}s` }}
    />
  );
}

function SectionEmpty() {
  return <p className="text-sm text-muted-foreground/60 py-2 pl-0.5">—</p>;
}

function XedOutRow({ label }: { label: string; itemKey: string }) {
  return (
    <div className="rounded-md border border-red-500/15 bg-red-500/[0.03] px-2.5 py-1.5 flex items-center gap-2">
      <IconX className="w-3.5 h-3.5 text-muted-foreground/45 shrink-0" />
      <span className="text-xs text-muted-foreground truncate line-through flex-1 min-w-0">
        {label}
      </span>
    </div>
  );
}

function EvaluatingRow({ label }: { label: string; itemKey: string }) {
  return (
    <div className="rounded-md border border-border/45 px-2.5 py-1.5 flex items-center gap-2 cause-map-evaluating">
      <span className="text-xs text-muted-foreground truncate">{label}</span>
    </div>
  );
}

function useXedFlash(animatedItems: AnimatedItem[]) {
  const flashingRef = useRef<Set<string>>(new Set());
  const handledRef = useRef<Set<string>>(new Set());
  const timersRef = useRef<Map<string, number>>(new Map());
  const [, bump] = useState(0);
  const force = useCallback(() => bump((n) => n + 1), []);

  useEffect(() => {
    for (const item of animatedItems) {
      if (item.status !== 'rejected') continue;
      if (handledRef.current.has(item.key)) continue;
      handledRef.current.add(item.key);
      flashingRef.current.add(item.key);
      force();
      const t = window.setTimeout(() => {
        flashingRef.current.delete(item.key);
        timersRef.current.delete(item.key);
        force();
      }, 2000);
      timersRef.current.set(item.key, t);
    }
  }, [animatedItems, force]);

  useEffect(() => {
    const timers = timersRef.current;
    return () => {
      timers.forEach(clearTimeout);
      timers.clear();
    };
  }, []);

  return (key: string) => flashingRef.current.has(key);
}

function AnimatingLevelBody({ level }: { level: CauseMapLevel }) {
  const [animatedItems, setAnimatedItems] = useState<AnimatedItem[]>([]);
  const [done, setDone] = useState(false);
  const levelKey = `${level.name}-${level.selectedKey}-${level.evaluations.map((e) => e.key).join(',')}`;

  // biome-ignore lint/correctness/useExhaustiveDependencies: levelKey is a stable derived string intentionally used as the sole trigger
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setDone(false);
    const items: AnimatedItem[] = level.evaluations.map((e) => ({
      ...e,
      status: 'idle' as CardStatus,
    }));
    setAnimatedItems(items);

    const staggerMs = Math.min(
      380,
      2400 / Math.max(level.evaluations.length, 1),
    );
    const evalDurationMs = 380;
    const timers: ReturnType<typeof setTimeout>[] = [];

    level.evaluations.forEach((evaluation, idx) => {
      const startDelay = idx * staggerMs;
      timers.push(
        setTimeout(() => {
          setAnimatedItems((prev) =>
            prev.map((it) =>
              it.key === evaluation.key ? { ...it, status: 'evaluating' } : it,
            ),
          );
        }, startDelay),
      );
      timers.push(
        setTimeout(() => {
          setAnimatedItems((prev) =>
            prev.map((it) =>
              it.key === evaluation.key
                ? {
                    ...it,
                    status: evaluation.relevant ? 'approved' : 'rejected',
                  }
                : it,
            ),
          );
        }, startDelay + evalDurationMs),
      );
    });

    const totalDuration =
      (level.evaluations.length - 1) * staggerMs + evalDurationMs + 320;
    timers.push(setTimeout(() => setDone(true), totalDuration));

    return () => timers.forEach(clearTimeout);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [levelKey]);

  const selected = level.evaluations.find((e) => e.key === level.selectedKey);
  const isFlashing = useXedFlash(animatedItems);

  if (done && selected) {
    return <SimpleChosen evaluation={selected} />;
  }

  return (
    <div className="space-y-1.5">
      {animatedItems.map((item) => {
        if (item.status === 'idle') {
          return (
            <div
              key={item.key}
              className="rounded-md border border-border/25 px-2.5 py-1.5 opacity-40"
            >
              <span className="text-xs text-muted-foreground">
                {item.label}
              </span>
            </div>
          );
        }
        if (item.status === 'evaluating') {
          return (
            <EvaluatingRow
              key={item.key}
              label={item.label}
              itemKey={item.key}
            />
          );
        }
        if (item.status === 'approved') {
          const full = level.evaluations.find((e) => e.key === item.key);
          return (
            <SimpleChosen
              key={item.key}
              evaluation={
                full ?? {
                  key: item.key,
                  label: item.label,
                  relevant: true,
                  reason: item.reason,
                }
              }
            />
          );
        }
        if (item.status === 'rejected' && isFlashing(item.key)) {
          return (
            <XedOutRow key={item.key} label={item.label} itemKey={item.key} />
          );
        }
        return null;
      })}
    </div>
  );
}

function SectionThinkingBlock() {
  return (
    <div className="rounded-lg border border-blue-500/15 bg-blue-500/[0.04] px-2 overflow-hidden flex justify-center">
      <AgentResolvingLoaderCompact />
    </div>
  );
}

function CauseMapFiveSections({
  levels,
  variant,
  analysisComplete,
  isLoading,
  rcaAgentRunning,
}: {
  levels: CauseMapLevel[];
  variant: 'live' | 'inspect';
  analysisComplete: boolean;
  isLoading: boolean;
  rcaAgentRunning: boolean;
}) {
  const frontierIndex = levels.length;
  const [expandedSections, setExpandedSections] = useState<Set<number>>(
    new Set(),
  );

  const toggleSection = useCallback((idx: number) => {
    setExpandedSections((prev) => {
      const next = new Set(prev);
      if (next.has(idx)) next.delete(idx);
      else next.add(idx);
      return next;
    });
  }, []);

  return (
    <div className="space-y-5 [&>*:first-child]:mt-0">
      {SECTION_TITLES.map((title, i) => {
        const level = levels[i];
        const isLatestLive =
          variant === 'live' &&
          !analysisComplete &&
          level &&
          i === levels.length - 1;
        const chosen = level
          ? level.evaluations.find((e) => e.key === level.selectedKey)
          : undefined;
        const isFrontier =
          !analysisComplete &&
          isLoading &&
          i === frontierIndex &&
          frontierIndex < SECTION_TITLES.length;
        const showThinkingHere =
          isFrontier && (rcaAgentRunning || levels.length === 0);

        const showMenu = level && chosen && !isLatestLive;

        return (
          <div key={title} className="space-y-2 cause-map-level-enter">
            <div className="flex items-center justify-between">
              <h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider">
                {title}
              </h3>
              {showMenu && (
                <SectionMenu
                  showRejected={expandedSections.has(i)}
                  onToggleRejected={() => toggleSection(i)}
                />
              )}
            </div>
            {showThinkingHere && <SectionThinkingBlock />}
            {!level &&
              !showThinkingHere &&
              (analysisComplete ? (
                <SectionEmpty />
              ) : (
                <SectionSkeleton index={i} />
              ))}
            {level && chosen && isLatestLive && (
              <AnimatingLevelBody level={level} />
            )}
            {level && chosen && !isLatestLive && (
              <SimpleChosen evaluation={chosen} />
            )}
            {level && !chosen && <SectionEmpty />}
            {level && expandedSections.has(i) && (
              <RejectedItemsList level={level} />
            )}
          </div>
        );
      })}
    </div>
  );
}

export function Iso14224Header({
  className,
  onClose,
}: {
  className?: string;
  onClose?: () => void;
}) {
  return (
    <header
      className={cn(
        'shrink-0 text-left py-2.5 px-4 border-b border-border/50 flex items-center justify-between',
        className,
      )}
    >
      <h2 className="text-xs font-semibold uppercase tracking-widest text-muted-foreground">
        ISO 14224 Cause Map
      </h2>
      {onClose && (
        <button
          type="button"
          onClick={onClose}
          className="p-0.5 rounded hover:bg-muted/60 text-muted-foreground/60 hover:text-foreground transition-colors cursor-pointer"
        >
          <IconX className="w-3.5 h-3.5" />
        </button>
      )}
    </header>
  );
}

export function CauseMapThinkingPanel({
  variant,
  levels,
  isLoading,
  rcaAgentRunning,
  className,
}: {
  variant: 'live' | 'inspect';
  levels: CauseMapLevel[];
  /** False while RCA page is loading — keeps skeletons on empty slots (incl. Python init). */
  isLoading: boolean;
  rcaAgentRunning: boolean;
  className?: string;
}) {
  const analysisComplete = variant === 'inspect' || !isLoading;

  return (
    <section
      className={cn(
        'rounded-xl border border-border/60 bg-background/80 px-4 py-5',
        className,
      )}
    >
      <CauseMapFiveSections
        levels={levels}
        variant={variant}
        analysisComplete={analysisComplete}
        isLoading={isLoading}
        rcaAgentRunning={rcaAgentRunning}
      />
    </section>
  );
}
