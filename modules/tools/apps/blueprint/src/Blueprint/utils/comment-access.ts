import type { AccessRightType } from "@/Blueprint/typings";

/** Anyone with blueprint access (READ or WRITE) may comment; only NONE is blocked. */
export function canCommentWithAccess(access: AccessRightType): boolean {
  return access !== "NONE";
}
