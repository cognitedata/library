import {
  fusionUrlForCdfResource,
  resolveCdfFusionViews,
} from "@/Blueprint/Blueprint/LinkControl/cdf-fusion-url";
import { normalizeLinkUrl } from "@/Blueprint/Blueprint/LinkControl/link-url";
import type { Link } from "@/Blueprint/Blueprint/LinkControl/types";
import { useRefreshOnSave } from "@/Blueprint/hooks/useRefreshOnSave";
import type { ManualLinkKind } from "@/Blueprint/utils/annotation-targets";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { CogniteOrnate } from "@/ornate";
import { cn } from "@/utils/ui";
import { Button, Dropdown } from "@cognite/cogs.js";
import {
  IconArrowsExchange,
  IconDots,
  IconExternalLink,
  IconLink,
  IconPencil,
  IconReplace,
  IconTrash,
  IconUnlink,
} from "@tabler/icons-react";
import type { Node as KonvaNode } from "konva/lib/Node";
import { type ReactNode, useMemo, useRef, useState } from "react";

import { LinkSearch } from "./LinkSearch";
import { PanelAction, PanelInPopupContext } from "./PanelAction";
import { WebLinkForm } from "./WebLinkForm";
import { LinkedRow } from "./elements";
import {
  FILE_ROW_UI,
  LINK_KIND_UI,
  type LinkedResource,
  cdfResourceOf,
  linkPanelIsEmpty,
  summarizeLinkSelection,
  webLinksOf,
} from "./link-panel-model";
import { useShapeLinkActions } from "./useShapeLinkActions";

const ICON_SIZE = 16;

export type ShapeLinkPanelProps = {
  ornate: CogniteOrnate | undefined;
  /** The items the panel is about: the selection, or the shape of a card. */
  nodes: readonly KonvaNode[];
  /** Viewers see what is linked and can open it, without edit actions. */
  canEdit: boolean;
  /** Shown above the panel when it has something to show (the Inspector's section heading). */
  heading?: ReactNode;
  className?: string;
  /**
   * The panel sits inside another popup (the toolbar or card header Link button): its own menu
   * then opens inside that popup, so a click in it doesn't count as a click outside.
   */
  inPopup?: boolean;
};

/** What the panel is busy with: a resource search or the web link form. */
type Mode = { type: "search"; kind: ManualLinkKind } | { type: "webLink"; index: number | null };

const openInNewTab = (url: string) => window.open(url, "_blank", "noopener,noreferrer");

function ResourceMenu({
  resource,
  canEdit,
  kinds,
  blockedReason,
  inPopup,
  onSearch,
  onOpen,
  onUnlink,
}: {
  resource: LinkedResource;
  canEdit: boolean;
  kinds: readonly ManualLinkKind[];
  blockedReason: string | undefined;
  inPopup: boolean;
  onSearch: (kind: ManualLinkKind) => void;
  onOpen: () => void;
  onUnlink: () => void;
}) {
  const hideMenu = useRef<(() => void) | null>(null);
  const run = (action: () => void) => () => {
    hideMenu.current?.();
    action();
  };
  const linkKind = resource.kind === "file" ? undefined : resource.kind;
  const editable = canEdit && linkKind != null;

  return (
    <Dropdown
      placement="bottom-end"
      appendTo={inPopup ? "parent" : undefined}
      onMount={(tippy: { hide: () => void }) => {
        hideMenu.current = () => tippy.hide();
      }}
      content={
        <div className="flex min-w-48 flex-col rounded-md border border-gray-200 bg-white p-1 shadow-lg">
          {editable && kinds.includes(linkKind) ? (
            <PanelAction
              label="Change"
              icon={<IconReplace size={ICON_SIZE} />}
              disabledReason={blockedReason}
              onClick={run(() => onSearch(linkKind))}
            />
          ) : null}
          {editable
            ? kinds
                .filter((kind) => kind !== linkKind)
                .map((kind) => (
                  <PanelAction
                    key={kind}
                    label={LINK_KIND_UI[kind].switchLabel}
                    icon={<IconArrowsExchange size={ICON_SIZE} />}
                    disabledReason={blockedReason}
                    onClick={run(() => onSearch(kind))}
                  />
                ))
            : null}
          <PanelAction
            label="Open in Search"
            icon={<IconExternalLink size={ICON_SIZE} />}
            onClick={run(onOpen)}
          />
          {editable ? (
            <PanelAction
              label="Unlink"
              danger
              icon={<IconUnlink size={ICON_SIZE} />}
              disabledReason={blockedReason}
              onClick={run(onUnlink)}
            />
          ) : null}
        </div>
      }
    >
      <Button
        type="ghost"
        size="small"
        className="flex-none"
        aria-label="More link actions"
        icon={<IconDots size={ICON_SIZE} />}
      />
    </Dropdown>
  );
}

function ResourceRow({ resource, menu }: { resource: LinkedResource; menu: ReactNode }) {
  const ui = resource.kind === "file" ? FILE_ROW_UI : LINK_KIND_UI[resource.kind];
  const KindIcon = ui.icon;
  return (
    <LinkedRow $accent={ui.accent} data-link-kind={resource.kind}>
      <KindIcon size={ICON_SIZE} className="link-row__icon" aria-hidden />
      <div className="min-w-0 flex-1">
        <div className="text-xs text-gray-600">
          {resource.kind === "file" ? "Sheet file" : "Linked to"}
        </div>
        <div className="break-words text-sm font-medium">{resource.name}</div>
        {resource.externalId !== resource.name ? (
          <div className="break-all text-xs text-gray-600">{resource.externalId}</div>
        ) : null}
      </div>
      {menu}
    </LinkedRow>
  );
}

function WebLinkRow({
  link,
  canEdit,
  blockedReason,
  onEdit,
  onRemove,
}: {
  link: Link;
  canEdit: boolean;
  blockedReason: string | undefined;
  onEdit: () => void;
  onRemove: () => void;
}) {
  const safeUrl = normalizeLinkUrl(link.url);
  return (
    <li className="flex min-w-0 items-center gap-1">
      <div className="min-w-0 flex-1">
        <PanelAction
          label={link.name}
          title={safeUrl ?? link.url}
          icon={<IconLink size={ICON_SIZE} />}
          trailing={<IconExternalLink size={14} />}
          onClick={() => {
            // Saved links without a scheme open as https; anything else is never opened.
            if (safeUrl !== null) openInNewTab(safeUrl);
          }}
        />
      </div>
      {canEdit ? (
        <>
          <DisabledReasonTooltip reason={blockedReason} alwaysRenderWrapper>
            <Button
              type="ghost"
              size="small"
              aria-label={`Edit link ${link.name}`}
              disabled={!!blockedReason}
              icon={<IconPencil size={ICON_SIZE} />}
              onClick={onEdit}
            />
          </DisabledReasonTooltip>
          <DisabledReasonTooltip reason={blockedReason} alwaysRenderWrapper>
            <Button
              type="ghost"
              size="small"
              aria-label={`Remove link ${link.name}`}
              disabled={!!blockedReason}
              icon={<IconTrash size={ICON_SIZE} />}
              onClick={onRemove}
            />
          </DisabledReasonTooltip>
        </>
      ) : null}
    </li>
  );
}

/**
 * Everything a shape links to, in one panel: the asset or time series (with Change, Switch, Open
 * in Search and Unlink), its web links, and the actions to add either. The Inspector, the selection
 * toolbar and the asset / time series card header all show this same panel.
 */
export function ShapeLinkPanel({
  ornate,
  nodes,
  canEdit,
  heading,
  className,
  inPopup = false,
}: ShapeLinkPanelProps) {
  // Undo, redo and edits elsewhere rewrite the node attrs; read them again after every save.
  useRefreshOnSave(ornate);
  const actions = useShapeLinkActions(ornate, nodes);
  const { config } = useAppConfig();
  const views = useMemo(() => resolveCdfFusionViews(config), [config]);
  /** The open search or form; it belongs to the item it was opened for. */
  const [busy, setBusy] = useState<{ mode: Mode; node: KonvaNode }>();

  const first = nodes[0];
  if (!first) return null;

  const mode = busy && busy.node === first ? busy.mode : undefined;
  const setMode = (next: Mode | undefined) =>
    setBusy(next ? { mode: next, node: first } : undefined);

  const { multiple, linkableCount, linkedCount, linked, kinds } = summarizeLinkSelection(nodes);
  // Web links are listed for one item; several can only be given a new one together.
  const webLinks = multiple ? [] : webLinksOf(first);
  if (linkPanelIsEmpty(nodes, canEdit)) return null;

  const blockedReason = canEdit ? actions.blockedReason : undefined;

  const renderEditor = () => {
    if (!canEdit || !mode) return null;
    if (mode.type === "search") {
      const kind = mode.kind;
      return (
        <LinkSearch
          key={kind}
          ornate={ornate}
          node={first}
          kind={kind}
          multiple={multiple}
          onCancel={() => setMode(undefined)}
          onPick={(resource) => {
            if (actions.link(kind, resource)) setMode(undefined);
          }}
        />
      );
    }
    const index = mode.index;
    return (
      <WebLinkForm
        key={index ?? "new"}
        initial={index === null ? undefined : webLinks[index]}
        onCancel={() => setMode(undefined)}
        onSubmit={(link) => {
          if (index === null) actions.addWebLink(link);
          else actions.updateWebLinks(webLinks.map((current, i) => (i === index ? link : current)));
          setMode(undefined);
        }}
      />
    );
  };

  const renderActions = () => {
    if (!canEdit || mode) return null;
    // A single linked item changes its link from the linked row's menu.
    const linkKinds = linked && !multiple ? [] : kinds;
    return (
      <div className="flex flex-col">
        {linkKinds.map((kind) => {
          const KindIcon = LINK_KIND_UI[kind].icon;
          return (
            <PanelAction
              key={kind}
              label={`${multiple ? LINK_KIND_UI[kind].bulkLabel : LINK_KIND_UI[kind].label}…`}
              icon={<KindIcon size={ICON_SIZE} />}
              disabledReason={blockedReason}
              onClick={() => setMode({ type: "search", kind })}
            />
          );
        })}
        <PanelAction
          label="Add web link…"
          icon={<IconLink size={ICON_SIZE} />}
          disabledReason={blockedReason}
          onClick={() => setMode({ type: "webLink", index: null })}
        />
        {multiple && linkedCount > 0 ? (
          <PanelAction
            label="Unlink selected"
            danger
            icon={<IconUnlink size={ICON_SIZE} />}
            disabledReason={blockedReason}
            onClick={actions.unlink}
          />
        ) : null}
      </div>
    );
  };

  return (
    <PanelInPopupContext.Provider value={inPopup}>
      <section
        aria-label="Link"
        className={cn("flex w-full min-w-0 flex-col", inPopup ? "gap-1" : "gap-2", className)}
      >
        {heading}
        {multiple && linkableCount > 0 ? (
          <div className="text-sm text-gray-700">
            {linkedCount} of {linkableCount} linked
          </div>
        ) : null}
        {linked ? (
          <ResourceRow
            resource={linked}
            menu={
              <ResourceMenu
                resource={linked}
                canEdit={canEdit}
                kinds={kinds}
                blockedReason={blockedReason}
                inPopup={inPopup}
                onSearch={(kind) => setMode({ type: "search", kind })}
                onOpen={() => openInNewTab(fusionUrlForCdfResource(cdfResourceOf(linked), views))}
                onUnlink={actions.unlink}
              />
            }
          />
        ) : null}
        {webLinks.length > 0 ? (
          <ul aria-label="Web links" className="m-0 flex list-none flex-col p-0">
            {webLinks.map((link, index) => (
              <WebLinkRow
                key={`${index}:${link.url}`}
                link={link}
                canEdit={canEdit}
                blockedReason={blockedReason}
                onEdit={() => setMode({ type: "webLink", index })}
                onRemove={() => {
                  if (mode?.type === "webLink") setMode(undefined);
                  actions.updateWebLinks(webLinks.filter((_, i) => i !== index));
                }}
              />
            ))}
          </ul>
        ) : null}
        {renderEditor()}
        {renderActions()}
      </section>
    </PanelInPopupContext.Provider>
  );
}
