/**
 * The way a rule group's scope is changed from outside the Rules drawer (the Inspector's RULES
 * section). The drawer owns the rule-graph save path (structural save, `markUserEdit`, the pending
 * snapshot), so it registers itself here and everything else asks it, instead of writing the rule
 * graph a second way. The drawer stays mounted (hidden) while a blueprint is open.
 */

/** One change to a group's scope. */
export type RuleScopeEdit = {
  groupId: string;
  /** The group's new scope (its tags); omitted leaves them as they are. */
  tags?: "all" | string[];
  /** Unlinked shapes (rule keys) that get the group by an explicit assignment. */
  addExplicit?: string[];
  /** Unlinked shapes (rule keys) whose explicit assignment of the group is removed. */
  removeExplicit?: string[];
};

type RuleScopeEditor = (edit: RuleScopeEdit) => boolean;

let editor: RuleScopeEditor | null = null;

/** Registers the drawer's handler; returns the unregister function. */
export function registerRuleScopeEditor(handler: RuleScopeEditor): () => void {
  editor = handler;
  return () => {
    if (editor === handler) editor = null;
  };
}

/** Whether a scope change can be made right now (the Rules drawer is mounted). */
export function isRuleScopeEditorAvailable(): boolean {
  return editor !== null;
}

/** Asks the Rules drawer to make the change and save it. False when it could not. */
export function requestRuleScopeEdit(edit: RuleScopeEdit): boolean {
  return editor ? editor(edit) : false;
}

/** `shapeRuleGroups` with the explicit assignments of `edit` applied (linked shapes untouched). */
export function withExplicitAssignmentEdit(
  shapeRuleGroups: Readonly<Record<string, string[]>>,
  edit: Pick<RuleScopeEdit, "groupId" | "addExplicit" | "removeExplicit">
): Record<string, string[]> {
  const next: Record<string, string[]> = { ...shapeRuleGroups };
  for (const key of edit.removeExplicit ?? []) {
    const rest = (next[key] ?? []).filter((id) => id !== edit.groupId);
    if (rest.length > 0) next[key] = rest;
    else delete next[key];
  }
  for (const key of edit.addExplicit ?? []) {
    const list = next[key] ?? [];
    if (!list.includes(edit.groupId)) next[key] = [...list, edit.groupId];
  }
  return next;
}
