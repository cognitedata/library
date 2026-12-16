import { Icon } from "@cognite/cogs.js";
import { useEffect, useMemo, useState } from "react";

const FUN_FACT_ROTATION_MS = 12_000;

const REPORT_FUN_FACTS = [
  "Report humor: a risk summary is just the blueprint telling on itself — politely, in bullet points.",
  "Dad joke corner: Why did the P&ID go to therapy? Too many unresolved lines.",
  "While you wait: markdown was invented in 2004 — same era people started blogging about their cats. Your report is more industrial.",
  'Tiny tip: saving a report freezes rule evaluation in time — handy when someone asks "what did we think last Tuesday?"',
  "Bench humor: if the spinner feels long, remember plants measure meetings in shift handovers. You're still faster than a turnaround planning session.",
  'Fun fact: "Hazard and Operability" studies love acronyms so much they named one HAZOP — because HA wasn\'t serious enough.',
];

const STEP_IDS = ["connect", "fetch", "analyze", "write"] as const;
type StepId = (typeof STEP_IDS)[number];

const STEP_LABELS: Record<StepId, string> = {
  connect: "Connecting to agent",
  fetch: "Fetching blueprint data",
  analyze: "Analyzing risks and rules",
  write: "Generating markdown report",
};

const STEP_JOKES: Record<StepId, string> = {
  connect: "Waking up the AI… it's not a morning person.",
  fetch: "Gathering all the squiggles and symbols… yes, that oval really is important.",
  analyze: 'Teaching the AI the difference between "concerning" and "catastrophic."',
  write: "Converting engineer-speak into human-readable insights… mostly.",
};

const STEP_PROGRESS: Record<number, number> = {
  0: 18,
  1: 42,
  2: 68,
  3: 90,
};

/** Exported for unit tests — maps backend progress text to a step index 0–3, or null if unknown. */
export function inferReportGenerationStep(progress: string | null): number | null {
  const t = progress?.trim();
  if (!t) return null;
  const s = t.toLowerCase();
  if (/markdown|writing|complet|final\s|response|generat.*report|report\s*body/i.test(s)) {
    return 3;
  }
  if (/risk|rule|analyz|evaluat|comment|thread|hazard/i.test(s)) {
    return 2;
  }
  if (/fetch|blueprint|data|tool|get_blueprint|dms|query|retriev|instance|shape/i.test(s)) {
    return 1;
  }
  if (/think|connect|agent|stream|start|python|run/i.test(s)) {
    return 0;
  }
  return null;
}

function stepStatus(currentIndex: number, stepIndex: number): "complete" | "current" | "pending" {
  if (stepIndex < currentIndex) return "complete";
  if (stepIndex === currentIndex) return "current";
  return "pending";
}

export type ReportGenerationLoadingProps = {
  blueprintName: string;
  generationProgress: string | null;
};

export function ReportGenerationLoading({
  blueprintName,
  generationProgress,
}: ReportGenerationLoadingProps) {
  const [tipIndex, setTipIndex] = useState(() =>
    Math.floor(Math.random() * REPORT_FUN_FACTS.length)
  );
  const [timeStep, setTimeStep] = useState(0);

  useEffect(() => {
    const id = window.setInterval(() => {
      setTipIndex((i) => (i + 1) % REPORT_FUN_FACTS.length);
    }, FUN_FACT_ROTATION_MS);
    return () => window.clearInterval(id);
  }, []);

  useEffect(() => {
    setTimeStep(0);
    const started = Date.now();
    const id = window.setInterval(() => {
      const elapsed = Date.now() - started;
      if (elapsed < 4000) setTimeStep(0);
      else if (elapsed < 12_000) setTimeStep(1);
      else if (elapsed < 28_000) setTimeStep(2);
      else setTimeStep(3);
    }, 400);
    return () => window.clearInterval(id);
  }, []);

  const inferred = useMemo(
    () => inferReportGenerationStep(generationProgress),
    [generationProgress]
  );

  const currentStepIndex = Math.min(3, Math.max(inferred ?? 0, timeStep));

  const progressPercent = STEP_PROGRESS[currentStepIndex] ?? 18;

  const steps = useMemo(
    () =>
      STEP_IDS.map((id, i) => ({
        id,
        label: STEP_LABELS[id],
        joke: STEP_JOKES[id],
        status: stepStatus(currentStepIndex, i),
      })),
    [currentStepIndex]
  );

  const title = blueprintName?.trim()
    ? `Generating report for ${blueprintName.trim()}`
    : "Generating report…";

  return (
    <output
      className="flex min-h-0 flex-1 flex-col items-stretch justify-center overflow-y-auto px-6 py-8"
      aria-busy="true"
      aria-label="Report generation in progress"
    >
      <div className="mx-auto flex w-full max-w-md flex-col rounded-xl border border-border bg-card px-6 py-8 shadow-sm">
        <h2 className="m-0 text-center text-base font-semibold leading-tight text-foreground">
          {title}
        </h2>

        <div
          className="mt-5 h-2 w-full shrink-0 overflow-hidden rounded-full bg-muted"
          role="progressbar"
          tabIndex={-1}
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={progressPercent}
          aria-valuetext={`Generating report, about ${progressPercent} percent`}
        >
          <div
            className="h-full rounded-full bg-emerald-600 transition-[width] duration-700 ease-out motion-reduce:transition-none"
            style={{ width: `${progressPercent}%` }}
          />
        </div>

        <div className="h-8 w-full shrink-0" aria-hidden />

        <ul className="m-0 flex list-none flex-col gap-4 p-0" aria-label="Report generation steps">
          {steps.map((step) => (
            <li key={step.id} className="flex items-start gap-3 text-left">
              <span
                className="mt-0.5 flex h-5 w-5 shrink-0 items-center justify-center"
                aria-hidden
              >
                {step.status === "complete" && (
                  <Icon type="Checkmark" className="text-emerald-600" size={18} />
                )}
                {step.status === "current" && (
                  <Icon type="Loader" className="animate-spin text-foreground" size={18} />
                )}
                {step.status === "pending" && (
                  <span className="block h-[18px] w-[18px] rounded-full border-2 border-muted-foreground/40" />
                )}
              </span>
              <span className="min-w-0 flex-1">
                <span
                  className={
                    step.status === "pending"
                      ? "block text-sm leading-snug text-muted-foreground"
                      : step.status === "current"
                        ? "block text-sm font-medium leading-snug text-foreground"
                        : "block text-sm leading-snug text-foreground/90"
                  }
                >
                  {step.label}
                </span>
                <span
                  className={
                    step.status === "pending"
                      ? "mt-1 block text-xs italic leading-relaxed text-muted-foreground/70"
                      : "mt-1 block text-xs italic leading-relaxed text-muted-foreground"
                  }
                >
                  {step.joke}
                </span>
              </span>
            </li>
          ))}
        </ul>

        {generationProgress?.trim() ? (
          <p className="mt-6 border-t border-border pt-4 text-center text-xs text-muted-foreground">
            <span className="sr-only">Latest status: </span>
            {generationProgress.trim()}
          </p>
        ) : null}

        <p
          className="mt-6 text-center text-sm italic leading-relaxed text-muted-foreground"
          aria-live="polite"
        >
          {REPORT_FUN_FACTS[tipIndex]}
        </p>
      </div>
    </output>
  );
}
