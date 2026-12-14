import type {
  BlueprintSaveOptions,
  LoadCanvasPhaseOk,
  LoadCanvasPhaseResult,
  LoadRulesPhaseResult,
  SaveBlueprintCommentInput,
} from "@/Blueprint/service/blueprint-dms.service";
import type {
  AccessRight,
  AccessRightType,
  AccessType,
  BlueprintComment,
  BlueprintDefinition,
  BlueprintReference,
  RuleBundle,
  RuleGroup,
  User,
} from "@/Blueprint/typings";
import type { CanvasShapeInstance, DigitalBlueprintInstance } from "@/utils/cdf/blueprint-types";
import type { CogniteClient } from "@cognite/sdk";

/** Mirrors {@link SetupValidation} from blueprint.service (avoid circular import). */
export type BlueprintServiceSetupValidation = {
  errorCode?: "DS-404" | "BP-403";
  dataSetId?: number;
  datasetAccess: "NONE" | "READ" | "WRITE";
  filesAccess: "NONE" | "READ" | "WRITE";
};

export type GlobalRuleGroupStub = { id: string; name: string; tags?: string[] };
export type GlobalRuleBundleStub = {
  id: string;
  name: string;
  description?: string;
};
export type GlobalRuleBundleWithGroupsStub = {
  id: string;
  name: string;
  ruleGroupIds: string[];
};

/**
 * Public instance API of the blueprint persistence layer (`BlueprintService` class).
 */
export interface IBlueprintService {
  client: CogniteClient;
  user: User;
  validateSetup(): Promise<BlueprintServiceSetupValidation>;
  isValidBlueprint(blueprint: BlueprintDefinition): boolean;
  isOwner(blueprint: BlueprintReference | BlueprintDefinition): boolean;
  getAccessRights(blueprint: BlueprintReference | BlueprintDefinition): AccessRightType;
  /** Blueprints not in Recently deleted. */
  list(): Promise<BlueprintReference[]>;
  /** Blueprints in Recently deleted, with `deletedAt` / `deletedBy`. */
  listRecentlyDeleted(): Promise<BlueprintReference[]>;
  listOne(externalId: string): Promise<BlueprintReference | null>;
  load(blueprintId: string): Promise<{
    definition: BlueprintDefinition;
    reference: BlueprintReference;
  }>;
  loadCanvasPhase(blueprintId: string): Promise<LoadCanvasPhaseResult>;
  loadRulesPhase(
    blueprintProps: DigitalBlueprintInstance,
    shapes: CanvasShapeInstance[]
  ): Promise<LoadRulesPhaseResult>;
  buildDefinitionCanvasOnly(phase: LoadCanvasPhaseOk): BlueprintDefinition;
  buildReferenceFromCanvasOk(phase: LoadCanvasPhaseOk): BlueprintReference;
  /** Delete: move to Recently deleted. */
  archive(blueprintId: string): Promise<void>;
  /** Whether a blueprint is in Recently deleted, read without loading its canvas. */
  getArchivedState(
    blueprintId: string
  ): Promise<{ archived: false } | { archived: true; blueprint: BlueprintReference }>;
  /** Take out of Recently deleted. */
  restore(blueprintId: string): Promise<void>;
  /** Delete permanently: the blueprint and everything it owns, except its comments. */
  delete(blueprintId: string): Promise<void>;
  save(
    rawBlueprint?: BlueprintDefinition,
    options?: BlueprintSaveOptions
  ): Promise<BlueprintReference>;
  /** The user changed this blueprint; the next save that writes anything moves "Last edited". */
  markUserEdit?(blueprintExternalId: string): void;
  /** The user removed these rule groups: the next save deletes this blueprint's link to each by id. */
  markRuleGroupsRemoved?(blueprintExternalId: string, ruleGroupIds: string[]): void;
  /** These rule groups are on the blueprint again: the next save must not delete their link by id. */
  markRuleGroupsRestored?(blueprintExternalId: string, ruleGroupIds: string[]): void;
  /** Saves BlueprintComment v4 context on the blueprint's older comments. Never throws. */
  backfillCommentContext?(blueprintId: string, blueprint: BlueprintDefinition): Promise<void>;
  /** Shapes left out of the next save whose previously saved version must be kept. */
  setShapesToKeepOnSave?(blueprintExternalId: string, ornateShapeIds: string[]): void;
  /** True when the last rule load read every group's rules, so empty groups are real. */
  isRuleLoadComplete?(blueprintExternalId: string): boolean;
  /** Rule ids the last save could not delete (library group rules, unlisted groups). */
  getUnconfirmedRuleDeletes?(blueprintExternalId: string): string[];
  listGlobalImportableRuleGroups(
    blueprintExternalId: string,
    alreadyLinkedGroupExternalIds: string[]
  ): Promise<GlobalRuleGroupStub[]>;
  listGlobalImportableRuleBundles(
    blueprintExternalId: string,
    alreadyLinkedBundleExternalIds: string[]
  ): Promise<GlobalRuleBundleStub[]>;
  listGlobalImportableRuleBundlesWithGroupIds(
    blueprintExternalId: string,
    alreadyLinkedBundleExternalIds: string[]
  ): Promise<GlobalRuleBundleWithGroupsStub[]>;
  importRuleGroupToBlueprint(
    blueprintExternalId: string,
    ruleGroupId: string,
    displayOrder: number,
    existingGroups?: RuleGroup[]
  ): Promise<RuleGroup[]>;
  importRuleBundleToBlueprint(
    blueprintExternalId: string,
    bundleId: string,
    alreadyLinkedGroupExternalIds: string[],
    bundleDisplayOrder: number,
    knownMemberGroupIds?: string[],
    existingGroups?: RuleGroup[]
  ): Promise<{ ruleGroups: RuleGroup[]; ruleBundles: RuleBundle[] }>;
  /** Copy a blueprint into a new one owned by the current user. */
  duplicate?(
    sourceExternalId: string,
    options: {
      name: string;
      visibility: AccessType;
      accessRights: AccessRight[];
      externalId?: string;
    }
  ): Promise<BlueprintReference>;
  /** Change visibility and the people with access; nothing else about the blueprint is saved. */
  updateAccess(
    externalId: string,
    accessRights?: AccessRight[],
    accessType?: AccessType
  ): Promise<void>;
  /** Change the name; nothing else about the blueprint is saved. */
  renameBlueprint?(externalId: string, name: string): Promise<void>;
  makeEmptyBlueprint(externalId: string): BlueprintDefinition;
  loadNonResolvedRootCommentsForBlueprint(blueprintExternalId: string): Promise<BlueprintComment[]>;
  loadCommentsForShape(
    blueprintExternalId: string,
    shapeId: string | null
  ): Promise<BlueprintComment[]>;
  saveBlueprintComment(input: SaveBlueprintCommentInput): Promise<string>;
  resolveBlueprintCommentRoot(commentExternalId: string): Promise<void>;
  loadRecentCommentsForBlueprints(
    blueprintExternalIds: string[],
    since: Date
  ): Promise<BlueprintComment[]>;
  touchLastOpened(blueprintExternalId: string): Promise<void>;
}
