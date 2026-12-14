import { hostOfLinkUrl, normalizeLinkUrl } from "@/Blueprint/Blueprint/LinkControl/link-url";
import type { Link } from "@/Blueprint/Blueprint/LinkControl/types";
import { useDismissOnEscape } from "@/utils/blocking-surfaces";
import { Button, Input } from "@cognite/cogs.js";
import { type KeyboardEvent, useEffect, useRef, useState } from "react";

type WebLinkFormProps = {
  /** The link being edited; adding a new one starts empty. */
  initial?: Link;
  onSubmit: (link: Link) => void;
  onCancel: () => void;
};

/** Name and address of one web link. Only http(s) addresses are taken; a bare host gets https. */
export function WebLinkForm({ initial, onSubmit, onCancel }: WebLinkFormProps) {
  const [draft, setDraft] = useState<Link>(initial ?? { name: "", url: "" });
  const normalizedUrl = normalizeLinkUrl(draft.url);
  const showUrlError = draft.url.trim() !== "" && normalizedUrl === null;
  const isEdit = initial != null;

  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    ref.current?.querySelector("input")?.focus();
  }, []);

  // Escape closes the form only, before the canvas sees it.
  useDismissOnEscape(onCancel);

  const submit = () => {
    if (normalizedUrl === null) return;
    onSubmit({ name: draft.name.trim() || hostOfLinkUrl(normalizedUrl), url: normalizedUrl });
  };

  const onKeyDown = (e: KeyboardEvent) => {
    if (e.key === "Enter") {
      e.preventDefault();
      submit();
    }
  };

  return (
    <div ref={ref} className="flex flex-col gap-1.5">
      <div className="text-sm font-medium">{isEdit ? "Edit web link" : "Add web link"}</div>
      <Input
        value={draft.name}
        placeholder="Name"
        aria-label="Link name"
        onChange={(e: { target: { value: string } }) =>
          setDraft((prev) => ({ ...prev, name: e.target.value }))
        }
        onKeyDown={onKeyDown}
      />
      <Input
        value={draft.url}
        placeholder="URL"
        aria-label="Web address"
        onChange={(e: { target: { value: string } }) =>
          setDraft((prev) => ({ ...prev, url: e.target.value }))
        }
        onKeyDown={onKeyDown}
      />
      {showUrlError ? (
        <span role="alert" className="text-xs text-[var(--cogs-text-icon--status-critical)]">
          Enter a web address like example.com
        </span>
      ) : null}
      <div className="flex gap-1.5">
        <Button type="primary" size="small" disabled={normalizedUrl === null} onClick={submit}>
          {isEdit ? "Save link" : "Add link"}
        </Button>
        <Button type="ghost" size="small" onClick={onCancel}>
          Cancel
        </Button>
      </div>
    </div>
  );
}
