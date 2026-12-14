import type { AccessType } from "@/Blueprint/typings";

export type VisibilityOption = { value: AccessType; label: string; description: string };

/** The one wording for blueprint visibility, used by the share box, duplicate box and Home list. */
export const VISIBILITY_OPTIONS: VisibilityOption[] = [
  { value: "PUBLIC", label: "Public", description: "Visible to everyone" },
  { value: "PROTECTED", label: "Protected", description: "Anyone with the link, not listed" },
  { value: "PRIVATE", label: "Private", description: "Only people with access" },
];

export function visibilityLabel(visibility: AccessType | undefined): string {
  return VISIBILITY_OPTIONS.find((o) => o.value === visibility)?.label ?? "Private";
}
