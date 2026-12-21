import type {
  AccessRight,
  AccessRightType,
  AccessType,
  BlueprintDefinition,
  BlueprintReference,
  RuleGroup,
  User,
} from "@/Blueprint/typings";
import { duplicateBlueprintWithIds } from "@/Blueprint/utils/duplicate-blueprint";
import { copyRuleToggles, ruleToggleScope } from "@/Blueprint/utils/rule-toggle-storage";
import type { CanvasShapeInstance, DigitalBlueprintInstance } from "@/utils/cdf/blueprint-types";
import { createLogger } from "@/utils/logger";
import { timed } from "@/utils/perf";
import type { CogniteClient } from "@cognite/sdk";
import { v4 as uuid } from "uuid";
import type { IBlueprintService } from "./IBlueprintService";
import { assertResolvableBlueprintUser } from "./blueprint-dms-helpers";
import BlueprintDMSService, {
  type BlueprintSaveOptions,
  type LoadCanvasPhaseOk,
  type LoadCanvasPhaseResult,
  type LoadRulesPhaseResult,
  type SaveBlueprintCommentInput,
} from "./blueprint-dms.service";
import { BlueprintInRecentlyDeletedError } from "./cdf-error-utils";

const log = createLogger("BlueprintService");

// DMS (Data Modeling Service) is now the only supported storage method

class BlueprintService implements IBlueprintService {
  client: CogniteClient;
  user: User;
  private readonly dmsService: BlueprintDMSService;

  constructor(client: CogniteClient, user: User) {
    this.client = client;
    this.user = user;
    this.dmsService = new BlueprintDMSService(client, user);
  }

  isOwner = (blueprintReference: BlueprintReference | BlueprintDefinition): boolean =>
    this.dmsService.isOwner(blueprintReference);

  getAccessRights = (
    blueprintReference: BlueprintReference | BlueprintDefinition
  ): AccessRightType => this.dmsService.getAccessRights(blueprintReference);

  async list(): Promise<BlueprintReference[]> {
    return await this.dmsService.list();
  }

  async listRecentlyDeleted(): Promise<BlueprintReference[]> {
    return await this.dmsService.listRecentlyDeleted();
  }

  /** Someone without access must not learn that the blueprint exists, deleted or not. */
  private withoutDeletedBlueprintLeak(error: unknown): unknown {
    if (
      error instanceof BlueprintInRecentlyDeletedError &&
      this.dmsService.getAccessRights(error.blueprint) === "NONE"
    ) {
      return new Error("You do not have access to view this blueprint");
    }
    return error;
  }

  /**
   * Whether a blueprint is in Recently deleted, without loading its canvas. Someone without access
   * gets an access error instead, so they can't learn that the blueprint exists.
   */
  async getArchivedState(
    blueprintId: string
  ): Promise<{ archived: false } | { archived: true; blueprint: BlueprintReference }> {
    const state = await this.dmsService.getArchivedState(blueprintId);
    if (state.archived && this.dmsService.getAccessRights(state.blueprint) === "NONE") {
      throw new Error("You do not have access to view this blueprint");
    }
    return state;
  }

  async load(blueprintId: string): Promise<{
    definition: BlueprintDefinition;
    reference: BlueprintReference;
  }> {
    const result = await this.dmsService.load(blueprintId).catch((error: unknown) => {
      throw this.withoutDeletedBlueprintLeak(error);
    });

    // Check access rights
    if (this.dmsService.getAccessRights(result.reference) === "NONE") {
      throw new Error("You do not have access to view this blueprint");
    }

    return result;
  }

  /** Phase A: canvas + access + user (no rules). */
  async loadCanvasPhase(blueprintId: string): Promise<LoadCanvasPhaseResult> {
    const r = await this.dmsService.loadCanvasPhase(blueprintId).catch((error: unknown) => {
      throw this.withoutDeletedBlueprintLeak(error);
    });
    if (r.kind === "ok") {
      const ref = this.dmsService.buildReferenceFromCanvasOk(r);
      if (this.dmsService.getAccessRights(ref) === "NONE") {
        throw new Error("You do not have access to view this blueprint");
      }
    }
    return r;
  }

  /** Phase B: rules + shape assignments (call after `loadCanvasPhase` ok). */
  async loadRulesPhase(
    blueprintProps: DigitalBlueprintInstance,
    shapes: CanvasShapeInstance[]
  ): Promise<LoadRulesPhaseResult> {
    return this.dmsService.loadRulesPhase(blueprintProps, shapes);
  }

  buildDefinitionCanvasOnly(phase: LoadCanvasPhaseOk): BlueprintDefinition {
    return this.dmsService.buildDefinitionCanvasOnly(phase);
  }

  buildReferenceFromCanvasOk(phase: LoadCanvasPhaseOk): BlueprintReference {
    return this.dmsService.buildReferenceFromCanvasOk(phase);
  }

  async archive(blueprintId: string): Promise<void> {
    // Defense-in-depth: Viewers cannot delete blueprints
    if (this.user.role === "viewer") {
      log.warn("Viewer attempted to delete blueprint:", blueprintId);
      throw new Error("You do not have permission to delete blueprints");
    }
    await this.dmsService.setArchived(blueprintId, true);
  }

  async restore(blueprintId: string): Promise<void> {
    if (this.user.role === "viewer") {
      log.warn("Viewer attempted to restore blueprint:", blueprintId);
      throw new Error("You do not have permission to restore blueprints");
    }
    await this.dmsService.setArchived(blueprintId, false);
  }

  async delete(blueprintId: string): Promise<void> {
    // Defense-in-depth: Viewers cannot delete blueprints
    if (this.user.role === "viewer") {
      log.warn("Viewer attempted to delete blueprint:", blueprintId);
      throw new Error("You do not have permission to delete blueprints");
    }

    return await this.dmsService.delete(blueprintId);
  }

  async save(
    rawBlueprint?: BlueprintDefinition,
    options?: BlueprintSaveOptions
  ): Promise<BlueprintReference> {
    const blueprint: BlueprintDefinition = rawBlueprint || this.makeEmptyBlueprint(uuid());

    // Guarantees a resolvable creator identity exists for this save. We intentionally do NOT
    // also require blueprint.createdBy to be resolvable here: ownership is an immutable
    // invariant enforced once, at creation, in BlueprintDMSService (see
    // `blueprintDefinitionToNodes`) — a blueprint whose createdBy is missing/unresolvable
    // (e.g. a brand-new "Untitled Blueprint") is saved under the current user rather than
    // rejected, so a stale/unknown createdBy can never block a save.
    assertResolvableBlueprintUser(this.user, "save");

    // Defense-in-depth: Viewers cannot save blueprints
    if (this.user.role === "viewer") {
      log.warn("Viewer attempted to save blueprint:", blueprint.externalId);
      throw new Error("You do not have permission to save blueprints");
    }

    return await (options !== undefined
      ? this.dmsService.save(blueprint, options)
      : this.dmsService.save(blueprint));
  }

  /** The user changed this blueprint; the next save that writes anything moves "Last edited". */
  markUserEdit(blueprintExternalId: string): void {
    this.dmsService.markUserEdit(blueprintExternalId);
  }

  /** The user removed these rule groups: the next save deletes this blueprint's link to each by id. */
  markRuleGroupsRemoved(blueprintExternalId: string, ruleGroupIds: string[]): void {
    this.dmsService.markRuleGroupsRemoved(blueprintExternalId, ruleGroupIds);
  }

  /** These rule groups are on the blueprint again: the next save must not delete their link by id. */
  markRuleGroupsRestored(blueprintExternalId: string, ruleGroupIds: string[]): void {
    this.dmsService.markRuleGroupsRestored(blueprintExternalId, ruleGroupIds);
  }

  /** Rule ids the last save of this blueprint was asked to delete but could not. */
  getUnconfirmedRuleDeletes(blueprintExternalId: string): string[] {
    return this.dmsService.getUnconfirmedRuleDeletes(blueprintExternalId);
  }

  /** Shapes left out of the next save whose previously saved version must be kept. */
  setShapesToKeepOnSave(blueprintExternalId: string, ornateShapeIds: string[]): void {
    this.dmsService.setShapesToKeepOnSave(blueprintExternalId, ornateShapeIds);
  }

  isRuleLoadComplete(blueprintExternalId: string): boolean {
    return this.dmsService.isRuleLoadComplete(blueprintExternalId);
  }

  listGlobalImportableRuleGroups(
    blueprintExternalId: string,
    alreadyLinkedGroupExternalIds: string[]
  ) {
    return this.dmsService.listGlobalImportableRuleGroups(
      blueprintExternalId,
      alreadyLinkedGroupExternalIds
    );
  }

  listGlobalImportableRuleBundlesWithGroupIds(
    blueprintExternalId: string,
    alreadyLinkedBundleExternalIds: string[]
  ) {
    return this.dmsService.listGlobalImportableRuleBundlesWithGroupIds(
      blueprintExternalId,
      alreadyLinkedBundleExternalIds
    );
  }

  importRuleGroupToBlueprint(
    blueprintExternalId: string,
    ruleGroupId: string,
    displayOrder: number,
    existingGroups?: RuleGroup[]
  ) {
    return this.dmsService.importRuleGroupToBlueprint(
      blueprintExternalId,
      ruleGroupId,
      displayOrder,
      existingGroups
    );
  }

  importRuleBundleToBlueprint(
    blueprintExternalId: string,
    bundleId: string,
    alreadyLinkedGroupExternalIds: string[],
    bundleDisplayOrder: number,
    knownMemberGroupIds?: string[],
    existingGroups?: RuleGroup[]
  ) {
    return this.dmsService.importRuleBundleToBlueprint(
      blueprintExternalId,
      bundleId,
      alreadyLinkedGroupExternalIds,
      bundleDisplayOrder,
      knownMemberGroupIds,
      existingGroups
    );
  }

  /**
   * Copy a blueprint (canvas, documents, time series, rules) into a new one owned by the current
   * user. Leaves nothing half-made behind if the save fails.
   */
  async duplicate(
    sourceExternalId: string,
    options: {
      name: string;
      visibility: AccessType;
      accessRights: AccessRight[];
      externalId?: string;
    }
  ): Promise<BlueprintReference> {
    if (this.user.role === "viewer") {
      throw new Error("You do not have permission to create blueprints");
    }
    const { definition } = await timed("duplicate:load", () => this.load(sourceExternalId));
    const targetExternalId = options.externalId || uuid();
    const { definition: copy, ids } = duplicateBlueprintWithIds(definition, {
      ...options,
      externalId: targetExternalId,
      owner: this.user,
      inheritedRuleGroups: this.dmsService.inheritedRuleGroupsOf(sourceExternalId),
    });
    this.dmsService.inheritRuleLoadCompleteness(copy.externalId, sourceExternalId);
    try {
      const saved = await timed("duplicate:save", () => this.save(copy, { newBlueprint: true }));
      // Which rules are switched on is per-user view state; the copy starts as the source is.
      const from = ruleToggleScope(this.client, this.user, sourceExternalId);
      const to = ruleToggleScope(this.client, this.user, copy.externalId);
      if (from && to) copyRuleToggles(from, to, ids);
      return saved;
    } catch (error) {
      try {
        await this.dmsService.delete(copy.externalId, { discardFailedCopy: true });
      } catch {
        // Best effort: the copy may not exist yet.
      }
      throw error;
    }
  }

  /** Change visibility and the people with access; nothing else about the blueprint is saved. */
  async updateAccess(externalId: string, accessRights?: AccessRight[], accessType?: AccessType) {
    if (this.user.role === "viewer") {
      throw new Error("You do not have permission to change access");
    }
    await this.dmsService.updateAccess(externalId, accessRights, accessType);
  }

  /** Change the name; nothing else about the blueprint is saved. */
  async renameBlueprint(externalId: string, name: string) {
    if (this.user.role === "viewer") {
      throw new Error("You do not have permission to rename blueprints");
    }
    await this.dmsService.renameBlueprint(externalId, name);
  }

  makeEmptyBlueprint = (externalId: string): BlueprintDefinition => ({
    externalId,
    name: "Untitled Blueprint",
    description: "",
    tags: [],
    aliases: [],
    createdBy: this.user,
    updatedBy: this.user,
    lastOpened: Date.now(),
    visibility: "PRIVATE",
    isArchived: false,
    ornateShapes: [],
    nonPDFFiles: [],
    timeSeriesTags: [],
    accessRights: [],
  });

  loadNonResolvedRootCommentsForBlueprint = (blueprintExternalId: string) =>
    this.dmsService.loadNonResolvedRootCommentsForBlueprint(blueprintExternalId);

  loadCommentsForShape = (blueprintExternalId: string, shapeId: string | null) =>
    this.dmsService.loadCommentsForShape(blueprintExternalId, shapeId);

  saveBlueprintComment = (input: SaveBlueprintCommentInput) =>
    this.dmsService.saveBlueprintComment(input);

  resolveBlueprintCommentRoot = (commentExternalId: string) =>
    this.dmsService.resolveBlueprintCommentRoot(commentExternalId);

  loadRecentCommentsForBlueprints = (blueprintExternalIds: string[], since: Date) =>
    this.dmsService.loadRecentCommentsForBlueprints(blueprintExternalIds, since);
}

export default BlueprintService;
