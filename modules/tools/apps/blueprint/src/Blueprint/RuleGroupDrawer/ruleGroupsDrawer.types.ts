import type { RuleBundle, RuleGroup } from "@/Blueprint/typings";
import type { ViewKinds } from "@/Blueprint/utils/rule-targeting";
import type React from "react";

/** What a row needs to show its groups' saved scope (one object while nothing in it changes). */
export interface RuleScopeView {
  kinds: ViewKinds;
  /** Names the canvas has for the externalIds in the groups' tags. */
  names: ReadonlyMap<string, string | undefined>;
  /** Groups in a bulk-apply bundle: they apply to all whatever their tags. */
  bulkGroupIds: ReadonlySet<string>;
}

/** Toggle/edit callbacks passed to memoized row components via a stable ref. */
export interface DrawerActions {
  handleToggleBundle: (bundle: RuleBundle, e: React.MouseEvent) => void;
  handleToggleBundleSwitch: (bundle: RuleBundle, on: boolean) => void;
  handleToggleGroupSwitch: (
    group: RuleGroup,
    containingBundle: RuleBundle | undefined,
    on: boolean
  ) => void;
  handleToggleGroup: (group: RuleGroup, e: React.MouseEvent, clickedBundle?: RuleBundle) => void;
  handleToggleRuleSwitch: (
    group: RuleGroup,
    ruleId: string,
    on: boolean,
    containingBundle?: RuleBundle
  ) => void;
  onDeleteRuleGroup: (group: RuleGroup) => void;
  handleDeleteBundle: (bundleId: string) => void;
  requestDeleteRuleGroup: (group: RuleGroup) => void;
  requestDeleteBundle: (bundleId: string) => void;
  setOpenBundles: React.Dispatch<React.SetStateAction<Record<string, boolean>>>;
  setOpenGroups: React.Dispatch<React.SetStateAction<Record<string, boolean>>>;
  openRuleGroupModal: (groupId: string) => void;
  setSelectedBundleId: (id: string | undefined) => void;
}

export interface BundleRowProps {
  bundle: RuleBundle;
  groups: RuleGroup[];
  scopeView?: RuleScopeView;
  isOpen: boolean;
  openGroups: Record<string, boolean>;
  hasEditAccess: boolean;
  explicitSaveInProgress: boolean;
  /** Id of the bundle, group or rule whose switch was last flipped (loader while rules evaluate). */
  evaluatingId?: string;
  highlightedGroupId?: string;
  actionsRef: React.MutableRefObject<DrawerActions>;
}

export interface UngroupedGroupRowProps {
  group: RuleGroup;
  scopeView?: RuleScopeView;
  isOpen: boolean;
  hasEditAccess: boolean;
  explicitSaveInProgress: boolean;
  /** Id of the bundle, group or rule whose switch was last flipped (loader while rules evaluate). */
  evaluatingId?: string;
  highlightedGroupId?: string;
  actionsRef: React.MutableRefObject<DrawerActions>;
}
