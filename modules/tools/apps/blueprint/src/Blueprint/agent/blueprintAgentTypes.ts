export type BlueprintWriteActionType =
  | "createRuleGroup"
  | "createRuleBundle"
  | "assignRuleGroup"
  | "toggleRuleGroup"
  | "toggleRuleBundle"
  | "unlinkRuleGroup"
  | "updateRule";

/** Serialized in chat tool result `data[0]` and in `pendingAction` until confirm. */
export type BlueprintActionPreviewSpec = {
  type: "blueprintActionPreview";
  actionType: BlueprintWriteActionType;
  summary: string;
  preview: unknown;
  pendingAction: unknown;
};
