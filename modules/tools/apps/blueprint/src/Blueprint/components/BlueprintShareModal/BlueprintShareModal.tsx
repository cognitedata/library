import type { AccessType, BlueprintReference } from "@/Blueprint/typings";
import { useToast } from "@/components/Toast";
import { useNavigation } from "@/contexts/NavigationContext";
import { Button, Modal } from "@cognite/cogs.js";
import { IconCopy } from "@tabler/icons-react";

import { ShareAccessFields } from "./ShareAccessFields";

export { profileOptionsForSharePicker } from "./ShareAccessFields";

/** `inert` (no pointer, no focus, no edits) for React 18, whose types don't know the attribute. */
const INERT = { inert: "" } as Record<string, string>;

export type BlueprintShareModalProps = {
  visible: boolean;
  blueprint: BlueprintReference | null;
  ownerEmail?: string;
  isSaving?: boolean;
  canManageVisibility?: boolean;
  canRemovePeople?: boolean;
  canAddPeople?: boolean;
  onCancel: () => void;
  onSave: (blueprint: BlueprintReference) => void;
  onBlueprintChange: (blueprint: BlueprintReference) => void;
};

export function BlueprintShareModal({
  visible,
  blueprint,
  ownerEmail,
  isSaving = false,
  canManageVisibility = false,
  canRemovePeople = false,
  canAddPeople = false,
  onCancel,
  onSave,
  onBlueprintChange,
}: BlueprintShareModalProps) {
  const { showToast } = useToast();
  const { buildBlueprintShareUrl } = useNavigation();

  const shareUrl = blueprint ? buildBlueprintShareUrl(blueprint.externalId) : "";
  const visibility = blueprint ? resolveVisibilityFromBlueprint(blueprint) : "PRIVATE";

  const copyLink = async () => {
    if (!shareUrl) return;
    try {
      await navigator.clipboard.writeText(shareUrl);
      showToast({
        title: "Link copied",
        message: "Blueprint link copied to clipboard.",
        variant: "success",
      });
    } catch {
      showToast({
        title: "Copy failed",
        message: "Could not copy the link. Try selecting it manually.",
        variant: "warning",
      });
    }
  };

  return (
    <Modal
      visible={visible}
      onCancel={onCancel}
      onOk={() => blueprint && onSave(blueprint)}
      width={560}
      title="Share this blueprint"
      footer={[
        <Button key="cancel" type="ghost" disabled={isSaving} onClick={onCancel}>
          Cancel
        </Button>,
        <Button
          key="save"
          type="primary"
          loading={isSaving}
          busyLabel="Saving…"
          disabled={!blueprint}
          onClick={() => blueprint && onSave(blueprint)}
        >
          Save
        </Button>,
      ]}
    >
      {/* The form stays in place while saving (inert: no edits, no focus), so nothing jumps. */}
      <div
        className="space-y-5"
        aria-busy={isSaving || undefined}
        {...(isSaving ? INERT : undefined)}
      >
        <section className="space-y-2">
          <h3 className="text-base font-semibold text-foreground">Link</h3>
          <p className="m-0 text-sm text-muted-foreground">
            Anyone with this link can open the blueprint if they have access.
          </p>
          <div className="flex items-center gap-2">
            <input
              type="text"
              readOnly
              value={shareUrl}
              aria-label="Blueprint share link"
              className="min-w-0 flex-1 rounded-md border border-border bg-muted/40 px-3 py-2 text-sm text-foreground"
            />
            <Button type="secondary" aria-label="Copy link" onClick={() => void copyLink()}>
              <IconCopy className="size-4" aria-hidden />
              Copy
            </Button>
          </div>
        </section>

        {blueprint ? (
          <ShareAccessFields
            visibility={visibility}
            accessRights={blueprint.accessRights ?? []}
            ownerEmail={ownerEmail}
            canManageVisibility={canManageVisibility}
            canRemovePeople={canRemovePeople}
            canAddPeople={canAddPeople}
            onVisibilityChange={(next: AccessType) =>
              onBlueprintChange({ ...blueprint, accessType: next, visibility: next })
            }
            onAccessRightsChange={(accessRights) =>
              onBlueprintChange({ ...blueprint, accessRights })
            }
          />
        ) : null}
      </div>
    </Modal>
  );
}

function resolveVisibilityFromBlueprint(blueprint: BlueprintReference): AccessType {
  return blueprint.visibility ?? blueprint.accessType ?? "PRIVATE";
}
