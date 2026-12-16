import { ShareAccessFields } from "@/Blueprint/components/BlueprintShareModal/ShareAccessFields";
import type { AccessRight, AccessType, BlueprintReference } from "@/Blueprint/typings";
import { defaultDuplicateName } from "@/Blueprint/utils/duplicate-blueprint";
import { Button, Modal } from "@cognite/cogs.js";
import { useEffect, useRef, useState } from "react";

export type DuplicateBlueprintModalProps = {
  /** The blueprint being copied; the modal is open while set. */
  source: BlueprintReference | null;
  /** The new copy's owner (the current user). */
  ownerEmail?: string;
  isDuplicating: boolean;
  onCancel: () => void;
  onDuplicate: (options: {
    name: string;
    visibility: AccessType;
    accessRights: AccessRight[];
  }) => void;
};

/** Name and sharing for a copy of a blueprint. Comments and the sharing list are not copied. */
export function DuplicateBlueprintModal({
  source,
  ownerEmail,
  isDuplicating,
  onCancel,
  onDuplicate,
}: DuplicateBlueprintModalProps) {
  const [name, setName] = useState(() => (source ? defaultDuplicateName(source.name) : ""));
  const [visibility, setVisibility] = useState<AccessType>("PRIVATE");
  const [accessRights, setAccessRights] = useState<AccessRight[]>([]);
  const inputRef = useRef<HTMLInputElement | null>(null);
  // Set when the modal opens; the name is focused and selected once the input exists.
  const selectNameRef = useRef(true);

  const selectName = (input: HTMLInputElement | null) => {
    inputRef.current = input;
    if (!input || !selectNameRef.current) return;
    selectNameRef.current = false;
    input.focus();
    input.select();
  };

  useEffect(() => {
    if (!source) return;
    setName(defaultDuplicateName(source.name));
    setVisibility("PRIVATE");
    setAccessRights([]);
    selectNameRef.current = true;
  }, [source]);

  // Runs after a new source's name has been rendered into the input.
  useEffect(() => {
    if (selectNameRef.current) selectName(inputRef.current);
  }, [name]);

  const trimmed = name.trim();
  const submit = () => {
    if (!trimmed || isDuplicating) return;
    onDuplicate({ name: trimmed, visibility, accessRights });
  };

  return (
    <Modal
      visible={source !== null}
      onCancel={() => !isDuplicating && onCancel()}
      title="Duplicate blueprint"
      width={560}
      footer={[
        <Button key="cancel" type="ghost" disabled={isDuplicating} onClick={onCancel}>
          Cancel
        </Button>,
        <Button
          key="duplicate"
          type="primary"
          loading={isDuplicating}
          busyLabel="Duplicating…"
          disabled={!trimmed}
          onClick={submit}
        >
          Duplicate
        </Button>,
      ]}
    >
      <div className="space-y-5">
        <section className="space-y-2">
          <label
            htmlFor="duplicate-blueprint-name"
            className="text-base font-semibold text-foreground"
          >
            Name
          </label>
          <input
            ref={selectName}
            id="duplicate-blueprint-name"
            type="text"
            value={name}
            disabled={isDuplicating}
            onChange={(e) => setName(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") submit();
            }}
            className="w-full rounded-md border border-border px-3 py-2 text-sm text-foreground"
          />
          <p className="m-0 text-xs text-muted-foreground">
            The blueprint, its documents, time series and rules are copied. Comments are not.
          </p>
        </section>
        <ShareAccessFields
          visibility={visibility}
          accessRights={accessRights}
          ownerEmail={ownerEmail}
          canManageVisibility={!isDuplicating}
          canRemovePeople={!isDuplicating}
          canAddPeople={!isDuplicating}
          visibilityDisabledReason="Duplicating…"
          onVisibilityChange={setVisibility}
          onAccessRightsChange={setAccessRights}
        />
      </div>
    </Modal>
  );
}
