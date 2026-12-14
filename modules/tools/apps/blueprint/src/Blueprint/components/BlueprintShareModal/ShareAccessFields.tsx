import type { AccessRight, AccessRightType, AccessType } from "@/Blueprint/typings";
import { VISIBILITY_OPTIONS, type VisibilityOption } from "@/Blueprint/utils/visibility-labels";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { resolveProfileDisplayName, useProfilesMap } from "@/contexts/ProfilesContext";
import { Button, Select } from "@cognite/cogs.js";
import { IconX } from "@tabler/icons-react";
import { useMemo, useState } from "react";

function normalizeEmail(email: string): string {
  return email.trim().toLowerCase();
}

export function profileOptionsForSharePicker(
  profileMap: Map<string, string>,
  accessRights: AccessRight[] | undefined,
  ownerEmail: string | undefined
): Array<{ label: string; value: string }> {
  const excluded = new Set<string>();
  const owner = ownerEmail?.trim().toLowerCase();
  if (owner) excluded.add(owner);
  for (const right of accessRights ?? []) {
    if (right.email) excluded.add(normalizeEmail(right.email));
  }

  const options: Array<{ label: string; value: string }> = [];
  for (const [email, displayName] of profileMap.entries()) {
    const normalized = normalizeEmail(email);
    if (excluded.has(normalized)) continue;
    options.push({
      value: normalized,
      label: displayName.trim() || email,
    });
  }
  options.sort((a, b) => a.label.localeCompare(b.label));
  return options;
}

export type ShareAccessFieldsProps = {
  visibility: AccessType;
  accessRights: AccessRight[];
  ownerEmail?: string;
  canManageVisibility: boolean;
  canRemovePeople: boolean;
  canAddPeople: boolean;
  /** Why visibility can't be changed, when `canManageVisibility` is false. */
  visibilityDisabledReason?: string;
  onVisibilityChange: (visibility: AccessType) => void;
  onAccessRightsChange: (accessRights: AccessRight[]) => void;
};

/** Visibility select and the people list: shared by the share box and the duplicate box. */
export function ShareAccessFields({
  visibility,
  accessRights,
  ownerEmail,
  canManageVisibility,
  canRemovePeople,
  canAddPeople,
  visibilityDisabledReason = "Owner only",
  onVisibilityChange,
  onAccessRightsChange,
}: ShareAccessFieldsProps) {
  const profileMap = useProfilesMap();
  const [selectedUserEmail, setSelectedUserEmail] = useState<string | null>(null);
  const userPickerOptions = useMemo(
    () => profileOptionsForSharePicker(profileMap, accessRights, ownerEmail),
    [profileMap, accessRights, ownerEmail]
  );
  const selectedVisibility =
    VISIBILITY_OPTIONS.find((o) => o.value === visibility) ?? VISIBILITY_OPTIONS[2];

  const addSelectedUser = () => {
    if (!selectedUserEmail || !canAddPeople) return;
    const email = normalizeEmail(selectedUserEmail);
    if (accessRights.some((r) => normalizeEmail(r.email) === email)) {
      setSelectedUserEmail(null);
      return;
    }
    const displayName = profileMap.get(email) ?? email;
    onAccessRightsChange([
      ...accessRights,
      { email, access: "READ" as AccessRightType, name: displayName },
    ]);
    setSelectedUserEmail(null);
  };

  const updateAccessRight = (email: string, access: AccessRightType) => {
    if (!canRemovePeople) return;
    const normalized = normalizeEmail(email);
    onAccessRightsChange(
      accessRights.map((r) =>
        normalizeEmail(r.email) === normalized ? { ...r, email: normalized, access } : r
      )
    );
  };

  const removeAccessRight = (email: string) => {
    if (!canRemovePeople) return;
    const normalized = normalizeEmail(email);
    onAccessRightsChange(accessRights.filter((r) => normalizeEmail(r.email) !== normalized));
  };

  return (
    <>
      <section className="space-y-2">
        <h3 className="text-base font-semibold text-foreground">Visibility</h3>
        <DisabledReasonTooltip
          reason={!canManageVisibility && visibilityDisabledReason}
          className="block"
        >
          <Select<AccessType>
            aria-label="Visibility"
            style={{ width: "100%" }}
            disabled={!canManageVisibility}
            value={selectedVisibility}
            options={VISIBILITY_OPTIONS}
            // The closed select shows the name; the open list also says what it means.
            formatOptionLabel={(option: VisibilityOption, meta: { context: string }) =>
              meta.context === "menu" ? (
                <div className="flex flex-col">
                  <span>{option.label}</span>
                  <span className="text-xs text-muted-foreground">{option.description}</span>
                </div>
              ) : (
                option.label
              )
            }
            onChange={(next: VisibilityOption) => onVisibilityChange(next.value)}
          />
        </DisabledReasonTooltip>
      </section>

      <section className="space-y-3">
        <h3 className="text-base font-semibold text-foreground">People with access</h3>
        {ownerEmail ? (
          <div className="flex items-center justify-between rounded-md border border-border px-3 py-2 text-sm">
            <div className="min-w-0">
              <div className="truncate font-medium text-foreground">
                {resolveProfileDisplayName(ownerEmail, profileMap)}
              </div>
              <div className="truncate text-xs text-muted-foreground">{ownerEmail}</div>
            </div>
            <span className="shrink-0 text-xs font-medium text-muted-foreground">Owner</span>
          </div>
        ) : null}

        {accessRights.map((right) => (
          <div
            key={right.email}
            className="flex flex-wrap items-center gap-2 rounded-md border border-border px-3 py-2"
          >
            <div className="min-w-0 flex-1">
              <div className="truncate text-sm font-medium text-foreground">
                {resolveProfileDisplayName(right.email, profileMap)}
              </div>
              <div className="truncate text-xs text-muted-foreground">{right.email}</div>
            </div>
            {canRemovePeople ? (
              <Select<AccessRightType>
                width={120}
                value={{
                  label: right.access === "WRITE" ? "Can edit" : "Can view",
                  value: right.access === "WRITE" ? "WRITE" : "READ",
                }}
                options={[
                  { label: "Can view", value: "READ" },
                  { label: "Can edit", value: "WRITE" },
                ]}
                onChange={(opt: { value: AccessRightType }) =>
                  updateAccessRight(right.email, opt.value)
                }
              />
            ) : (
              <span className="shrink-0 text-xs font-medium text-muted-foreground">
                {right.access === "WRITE" ? "Can edit" : "Can view"}
              </span>
            )}
            {canRemovePeople ? (
              <Button
                type="ghost"
                aria-label={`Remove access for ${right.email}`}
                onClick={() => removeAccessRight(right.email)}
              >
                <IconX className="size-4" aria-hidden />
              </Button>
            ) : null}
          </div>
        ))}

        {canAddPeople ? (
          <div className="flex flex-wrap items-end gap-2">
            <div className="min-w-[220px] flex-1">
              <Select<string>
                style={{ width: "100%" }}
                placeholder="Add people…"
                value={
                  selectedUserEmail
                    ? {
                        label: profileMap.get(selectedUserEmail) ?? selectedUserEmail,
                        value: selectedUserEmail,
                      }
                    : undefined
                }
                options={userPickerOptions}
                onChange={(opt: { value: string; label: string } | null) =>
                  setSelectedUserEmail(opt?.value ?? null)
                }
              />
            </div>
            <Button type="secondary" disabled={!selectedUserEmail} onClick={addSelectedUser}>
              Add
            </Button>
          </div>
        ) : null}
      </section>
    </>
  );
}
