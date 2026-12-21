import { useObscureToasts } from "@/components/Toast/ToastProvider";
import { LAYER_CLASS } from "@/utils/layers";
import { cn } from "@/utils/ui";
import { Icon } from "@cognite/cogs.js";
import { useEffect, useMemo, useState } from "react";

export type BlueprintLoadOverlayPhase = "dms" | "blueprint" | "resources";

export type BlueprintLoadingOverlayProps = {
  /** @deprecated Prefer loadActiveStepIndex for finer-grained checklist progression. */
  phase?: BlueprintLoadOverlayPhase;
  /** Which checklist row is active (1-based; 0 = CDF always complete). */
  loadActiveStepIndex?: number;
  variant?: "loading" | "saving";
  saveStage?: "waiting" | "writing";
  blueprintName?: string;
  /** What the save is waiting for (shown under the title while saving). */
  statusText?: string;
  /**
   * True while the load is held until the user answers a dialog above the overlay ("Keep your
   * unsaved changes?"). The active step reads "Waiting for your choice", with no spinner: nothing
   * is working until the user chooses.
   */
  waitingForChoice?: boolean;
};

const LOAD_PROGRESS_BY_STEP: Record<number, number> = {
  1: 22,
  2: 44,
  3: 68,
  4: 88,
  5: 100,
};

/** How long each fun fact stays visible before rotating (long lines need time to read). */
const FUN_FACT_ROTATION_MS = 12_000;

const LOAD_FUN_FACTS = [
  "Fun fact: Plumber comes from plumbum — Latin for lead. Ancient pipes were metal; yours are mostly waiting on pixels.",
  "Tiny P&ID trivia: a D in an instrument bubble usually means differential — not delicious. (We checked. It's differential.)",
  "While you wait: ISA-5.1 has been standardizing “what does this squiggle mean?” since 1984 — the same year the Mac said hello.",
  "Loading lore: Allen-Bradley started in 1903 — over a century of people squinting at panels before this spinner.",
  "Bench humor: plants brag about uptime in years. If this load feels long, tell them you're still beating MTBF for a browser tab.",
  "Did you know? Nikola Tesla patented the Tesla coil in 1891 — same rough era as early industrial instrumentation catalogs. Sparks everywhere.",
];

const SAVE_FUN_FACTS = [
  "Saving lore: the first industrial historians wrote everything in logbooks. You're doing the same thing, but with fewer ink stains.",
  "Fun fact: CTRL+S energy is immortal. So is closing the tab before save finishes — please don't.",
  "While we persist: DMS eventual consistency is like a pneumatic tube. Your blueprint is in the tube; we're watching for the whoosh at the other end.",
  "Cheeky reminder: plants measure downtime in minutes. This save is aiming for seconds — we're competitive.",
  "Did you know? ISA tags and browser tabs both punish typos. At least we're only saving, not re-tubing a column.",
  "Patience, operator: Allen-Bradley panels didn't autosave either. Progress looks like a spinner, not a ladder logic rung.",
];

const LOAD_STEP_IDS = ["cdf", "dms", "shapes", "diagrams", "resources"] as const;
type LoadStepId = (typeof LOAD_STEP_IDS)[number];

const LOAD_STEP_LABELS: Record<LoadStepId, string> = {
  cdf: "Connected to CDF",
  dms: "Loading tags, rules, files & comments",
  shapes: "Importing shapes onto blueprint",
  diagrams: "Loading diagrams & annotations",
  resources: "Evaluating rules & live sensor data",
};

const SAVE_STEP_IDS = ["cdf", "export", "persist", "handoff"] as const;
type SaveStepId = (typeof SAVE_STEP_IDS)[number];

const SAVE_STEP_LABELS: Record<SaveStepId, string> = {
  cdf: "Connected to CDF",
  export: "Capturing blueprint & rule changes",
  persist: "Writing blueprint to CDF",
  handoff: "Finishing up so you can leave",
};

/** "waiting": the active step is held until the user answers (no spinner). */
/** The active load step's text while the load waits on a dialog. */
export const WAITING_FOR_CHOICE_LABEL = "Waiting for your choice";

type StepStatus = "complete" | "current" | "waiting" | "pending";

function phaseToLoadActiveStep(phase: BlueprintLoadOverlayPhase): number {
  if (phase === "dms") return 1;
  if (phase === "blueprint") return 3;
  return 4;
}

function checklistStatus(stepIndex: number, activeIndex: number): StepStatus {
  if (stepIndex === 0) return "complete";
  if (stepIndex < activeIndex) return "complete";
  if (stepIndex === activeIndex) return "current";
  return "pending";
}

function OverlayStepList({
  steps,
  ariaLabel,
}: {
  steps: { id: string; label: string; status: StepStatus }[];
  ariaLabel: string;
}) {
  return (
    <>
      <div className="h-8 w-full shrink-0" aria-hidden />

      <ul className="m-0 flex list-none flex-col gap-3 p-0" aria-label={ariaLabel}>
        {steps.map((step) => (
          <li
            key={step.id}
            data-step-id={step.id}
            data-step-status={step.status}
            className="flex items-start gap-3 text-left"
          >
            <span className="mt-0.5 flex h-5 w-5 shrink-0 items-center justify-center" aria-hidden>
              {step.status === "complete" && (
                <Icon type="Checkmark" className="text-emerald-600" size={18} />
              )}
              {step.status === "current" && (
                <Icon type="Loader" className="animate-spin text-slate-700" size={18} />
              )}
              {step.status === "waiting" && (
                <span className="block h-[18px] w-[18px] rounded-full border-2 border-slate-700" />
              )}
              {step.status === "pending" && (
                <span className="block h-[18px] w-[18px] rounded-full border-2 border-slate-300" />
              )}
            </span>
            <span
              className={
                step.status === "pending"
                  ? "text-sm leading-snug text-slate-400"
                  : step.status === "current" || step.status === "waiting"
                    ? "text-sm font-medium leading-snug text-slate-900"
                    : "text-sm leading-snug text-slate-600"
              }
            >
              {step.label}
            </span>
          </li>
        ))}
      </ul>
    </>
  );
}

export function BlueprintLoadingOverlay({
  phase = "dms",
  loadActiveStepIndex,
  variant = "loading",
  saveStage,
  blueprintName,
  statusText,
  waitingForChoice = false,
}: BlueprintLoadingOverlayProps) {
  useObscureToasts();
  const funFacts = variant === "saving" ? SAVE_FUN_FACTS : LOAD_FUN_FACTS;
  const [tipIndex, setTipIndex] = useState(() => Math.floor(Math.random() * funFacts.length));

  const resolvedSaveStage: "waiting" | "writing" =
    saveStage ?? (statusText ? "waiting" : "writing");
  const [saveProgressCreep, setSaveProgressCreep] = useState(65);

  useEffect(() => {
    setTipIndex(Math.floor(Math.random() * funFacts.length));
    const id = window.setInterval(() => {
      setTipIndex((i) => (i + 1) % funFacts.length);
    }, FUN_FACT_ROTATION_MS);
    return () => window.clearInterval(id);
  }, [variant, funFacts]);

  useEffect(() => {
    if (variant !== "saving" || resolvedSaveStage !== "writing") return;
    setSaveProgressCreep(65);
    const id = window.setInterval(() => {
      setSaveProgressCreep((p) => (p >= 92 ? p : p + 1));
    }, 280);
    return () => window.clearInterval(id);
  }, [variant, resolvedSaveStage]);

  const resolvedLoadActiveStep = loadActiveStepIndex ?? phaseToLoadActiveStep(phase);

  const progress =
    variant === "saving"
      ? resolvedSaveStage === "writing"
        ? saveProgressCreep
        : 35
      : (LOAD_PROGRESS_BY_STEP[resolvedLoadActiveStep] ?? 88);

  const loadSteps = useMemo(
    () =>
      LOAD_STEP_IDS.map((id, index) => {
        const status = checklistStatus(index, resolvedLoadActiveStep);
        if (status === "current" && waitingForChoice) {
          return { id, label: WAITING_FOR_CHOICE_LABEL, status: "waiting" as StepStatus };
        }
        return { id, label: LOAD_STEP_LABELS[id], status };
      }),
    [resolvedLoadActiveStep, waitingForChoice]
  );

  const saveSteps = useMemo(() => {
    if (resolvedSaveStage === "waiting") {
      const waitingLabel = statusText || "Getting pages ready";
      return [
        { id: "cdf", label: SAVE_STEP_LABELS.cdf, status: "complete" as StepStatus },
        { id: "waiting", label: waitingLabel, status: "current" as StepStatus },
        { id: "persist", label: SAVE_STEP_LABELS.persist, status: "pending" as StepStatus },
        { id: "handoff", label: SAVE_STEP_LABELS.handoff, status: "pending" as StepStatus },
      ];
    }
    return [
      { id: "cdf", label: SAVE_STEP_LABELS.cdf, status: "complete" as StepStatus },
      { id: "export", label: SAVE_STEP_LABELS.export, status: "complete" as StepStatus },
      { id: "persist", label: SAVE_STEP_LABELS.persist, status: "current" as StepStatus },
      { id: "handoff", label: SAVE_STEP_LABELS.handoff, status: "pending" as StepStatus },
    ];
  }, [resolvedSaveStage, statusText]);

  const trimmedName = blueprintName?.trim();
  const title =
    variant === "saving"
      ? trimmedName
        ? `Saving ${trimmedName}`
        : "Saving blueprint…"
      : trimmedName
        ? `Loading ${trimmedName}`
        : "Loading blueprint…";

  const progressLabel =
    variant === "saving"
      ? `Saving blueprint, about ${progress} percent`
      : `Loading blueprint, about ${progress} percent`;

  return (
    <div
      className={cn(
        "fixed inset-0 flex items-center justify-center bg-slate-900/20 backdrop-blur-sm",
        LAYER_CLASS.overlay
      )}
      role="presentation"
      aria-busy="true"
    >
      <div className="mx-4 flex w-full max-w-md flex-col rounded-2xl border border-slate-200/90 bg-white px-8 py-12 shadow-xl">
        <h1 className="m-0 text-center text-lg font-semibold leading-tight text-slate-900">
          {title}
        </h1>
        {variant === "saving" && statusText && resolvedSaveStage !== "waiting" ? (
          <p className="m-0 mt-2 text-center text-sm text-slate-500" aria-live="polite">
            {statusText}
          </p>
        ) : null}

        <div
          className="mt-6 h-2 w-full shrink-0 overflow-hidden rounded-full bg-slate-200"
          role="progressbar"
          tabIndex={-1}
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={progress}
          aria-valuetext={progressLabel}
        >
          <div
            className="h-full rounded-full bg-emerald-600 transition-[width] duration-700 ease-out motion-reduce:transition-none"
            style={{ width: `${progress}%` }}
          />
        </div>

        <OverlayStepList
          steps={variant === "saving" ? saveSteps : loadSteps}
          ariaLabel={variant === "saving" ? "Saving steps" : "Loading steps"}
        />

        <div className="h-5 w-full shrink-0" aria-hidden />

        <p
          className="m-0 text-center text-sm italic leading-relaxed text-slate-500"
          aria-live="polite"
        >
          {funFacts[tipIndex % funFacts.length]}
        </p>
      </div>
    </div>
  );
}
