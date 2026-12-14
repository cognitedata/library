import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate/ornate";
import type { InstanceReference } from "@/utils/cdf/instance-reference";
import type Konva from "konva";

export type ShapeRuleGroups = Record<string, string[]>;

/** What to check: every sheet on the blueprint, or one sheet. */
export type UpdateScope = { sheetId?: string };

/** A sheet on the blueprint: a document shape. Each page of a split document is its own sheet. */
export type BlueprintSheet = {
  id: string;
  node: Konva.Node;
  label: string;
};

/** A box in canvas coordinates (the main layer's). */
export type UpdateRect = { x: number; y: number; width: number; height: number };

export type UpdateRowKind = "added" | "removed" | "assetChanged" | "moved" | "version";

/** One change in the Updates tab. */
export type UpdateRow = {
  /** Identifies this change on its sheet. Declined changes are remembered by it. */
  key: string;
  title: string;
  detail?: string;
  kind: UpdateRowKind;
  /** Where the box is now (removed, asset changed, moved). */
  before?: UpdateRect;
  /** Where the box will be (added, moved). */
  after?: UpdateRect;
  /** Asset changed: the tags the highlight is labelled with. */
  tagChange?: { from: string; to: string };
  /** Why this change can't be accepted now (e.g. its box or sheet is locked). */
  blocked?: string;
  /** Set on changes that only make sense together with another change of the same sheet. */
  dependsOn?: string;
};

/** One kind of change on a sheet ("Added", "Removed", ...) and what it covers. */
export type UpdateChangeGroup = {
  id: string;
  label: string;
  rows: UpdateRow[];
};

/** A shape whose link an update changed, so the rule groups that go with each link can follow. */
export type LinkChange = {
  shapeKey: string;
  linkAttr: string;
  before: string | undefined;
  after: string | undefined;
};

/** What applying one sheet's changes did; the canvas is already changed. */
export type AppliedSheetUpdate = {
  /** The shape → rule group map after the change; recorded in the same undo step. */
  updateShapeRuleGroups?: (blueprint: BlueprintDefinition) => ShapeRuleGroups;
  /** Rule keys of shapes that were added or changed: rule evaluation paints them. */
  touchedKeys: string[];
  /** Rule keys of shapes that were removed: their cards and comment threads close. */
  removedKeys: string[];
  linkChanges: LinkChange[];
  /** Annotation boxes left alone because they (or their sheet) are locked. */
  skippedLockedBoxes?: number;
  /** Set when the whole sheet was left alone because it no longer matches what was checked. */
  skippedReason?: string;
};

export type UpdateApplyContext = {
  ornate: CogniteOrnate;
  blueprint: BlueprintDefinition | undefined;
};

/** Changes one source found on one sheet. */
export type PendingSheetUpdate = {
  sourceId: string;
  sheetId: string;
  groups: UpdateChangeGroup[];
  /** Plain-language remarks shown with the sheet, e.g. which boxes will be skipped. */
  notes?: string[];
  /** Set when applying swaps the sheet's document: what the "After" view of the sheet shows. */
  afterDocument?: { fileReference: InstanceReference; fileId?: number; fileName?: string };
  /** Finish network work before opening the synchronous undo batch. */
  prepare?: () => Promise<void>;
  /**
   * Loads what the "after" view needs (e.g. the annotations of a new document version) and returns
   * the groups again, now with their geometry. Cached by the source.
   */
  preview?: (signal: AbortSignal) => Promise<UpdateChangeGroup[]>;
  /**
   * Changes the canvas; runs inside the update's undo step, re-checking the live canvas. `accepted`
   * holds the keys of the rows to apply; leaving it out applies all of them.
   */
  apply: (context: UpdateApplyContext, accepted?: ReadonlySet<string>) => AppliedSheetUpdate;
};

/** A sheet a source could not check, with the reason in plain language. */
export type SheetCheckError = {
  sourceId: string;
  sheetId: string;
  message: string;
};

export type UpdateDetectContext = {
  ornate: CogniteOrnate;
  blueprint: BlueprintDefinition | undefined;
  sheets: readonly BlueprintSheet[];
  signal: AbortSignal;
};

/** Sheets without an entry are up to date. */
export type SourceCheckResult = {
  changes: PendingSheetUpdate[];
  errors: SheetCheckError[];
  /** These sheets have no readable source, or their replacement owns the annotation diff. */
  skipChecks?: { sourceId: string; sheetId: string }[];
};

/**
 * Something that can bring a blueprint's sheets up to date with CDF (annotations, file
 * versions, ...). The Updates tab shows every source's changes per sheet.
 */
export type BlueprintUpdateSource = {
  id: string;
  /** Undo-step name when this source's changes are applied. */
  historyLabel: string;
  detect: (context: UpdateDetectContext) => Promise<SourceCheckResult>;
  /**
   * Finds the changes again without going to CDF, from what the last `detect` read, against the
   * canvas as it is now. Sources without it keep the changes they last found.
   */
  rediff?: (context: Omit<UpdateDetectContext, "signal">) => SourceCheckResult;
};

/** One sheet in the Updates tab. */
export type SheetUpdateView = {
  id: string;
  label: string;
  groups: UpdateChangeGroup[];
  errors: string[];
  notes?: string[];
  /** Why the sheet's changes can't be applied right now (e.g. it is locked). */
  blockedReason?: string;
};

export type SheetUpdateReport = SheetUpdateView & {
  changes: PendingSheetUpdate[];
};

export type BlueprintUpdateReport = {
  /** Sheets with changes or errors, in canvas order. */
  sheets: SheetUpdateReport[];
  checkedSheetCount: number;
  /** What the sources could not check, kept so a local re-diff reports the same. */
  errors: SheetCheckError[];
  /** Sheets a source left to another source's changes, kept for the same reason. */
  skipChecks: { sourceId: string; sheetId: string }[];
};
