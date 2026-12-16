import StatusMessage from "@/Blueprint/StatusMessage";
import { BlueprintShareModal } from "@/Blueprint/components/BlueprintShareModal/BlueprintShareModal";
import { DeleteBlueprintModal } from "@/Blueprint/components/DeleteBlueprintModal/DeleteBlueprintModal";
import { DuplicateBlueprintModal } from "@/Blueprint/components/DuplicateBlueprintModal/DuplicateBlueprintModal";
import { renderCommentText } from "@/Blueprint/components/ShapeCommentPanel";
import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import {
  type HomeOwnerFilter,
  type HomeSortField,
  useHomeViewModel,
} from "@/Blueprint/hooks/useHomeViewModel";
import { useDuplicateBlueprintMutation } from "@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation";
import { useRenameBlueprintMutation } from "@/Blueprint/hooks/useMutation/useRenameBlueprintMutation";
import useUpdateAccessMutation from "@/Blueprint/hooks/useMutation/useUpdateAccessMutation";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { BlueprintReference } from "@/Blueprint/typings";
import {
  type BlueprintActionId,
  getBlueprintActionAvailability,
  getBlueprintActionDisabledReasons,
  getVisibleBlueprintActions,
  separatorBeforeMenuItem,
} from "@/Blueprint/utils/blueprint-actions";
import { resolveVisibility } from "@/Blueprint/utils/resolve-visibility";
import { getShareCapabilities } from "@/Blueprint/utils/share-capabilities";
import { visibilityLabel } from "@/Blueprint/utils/visibility-labels";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/aura/dropdown-menu";
import { Button, Flex, Select, Tooltip } from "@cognite/cogs.js";
import {
  IconCheck,
  IconChevronDown,
  IconChevronRight,
  IconDots,
  IconSearch,
  IconX,
} from "@tabler/icons-react";
import dayjs from "dayjs";
import { type FC, Fragment, useRef, useState } from "react";
import { useRecoilValue } from "recoil";
import { styled } from "styled-components";
import { v4 as uuid } from "uuid";

import { resolveProfileDisplayName, useProfilesMap } from "@/contexts/ProfilesContext";
import { cn } from "@/utils";
import {
  getActivityLastChecked,
  getBlueprintCommentsLastSeen,
  isCommentAcknowledged,
} from "@/utils/commentReadState";

const PageWrapper = styled.div`
  width: 100%;
  min-height: 100%;
`;

const BlueprintTable = styled.table`
  width: 100%;
  table-layout: fixed;
  border-collapse: collapse;
  
  thead {
    tr {
      height: 40px;
      border-bottom: 2px solid var(--cogs-greyscale-grey4);
    }
    th {
      text-align: left;
      font-weight: 600;
      padding: 8px 16px;
      cursor: pointer;
      user-select: none;
      position: relative;
      
      &:hover {
        background: var(--cogs-greyscale-grey2);
      }
      
      &.sortable::after {
        content: '⇅';
        margin-left: 8px;
        opacity: 0.3;
      }
      
      &.sorted-asc::after {
        content: '↑';
        opacity: 1;
      }
      
      &.sorted-desc::after {
        content: '↓';
        opacity: 1;
      }
    }
  }
  
  tbody {
    tr {
      height: 48px;
    }
    tr.blueprint-row {
      cursor: pointer;
      transition: background 0.15s ease;
      
      &:hover {
        background: #f9fafb;
      }
    }
    td {
      border-bottom: 1px solid var(--cogs-greyscale-grey3);
      padding: 8px 16px;
      
      &:first-child {
        border-radius: 8px 0 0 8px;
      }
      &:last-child {
        border-radius: 0 8px 8px 0;
      }
    }
  }
`;

const PaginationWrapper = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-top: 24px;
  padding: 16px 0;
  
  .pagination-info {
    color: var(--cogs-greyscale-grey7);
    font-size: 14px;
  }
  
  .pagination-controls {
    display: flex;
    gap: 8px;
    align-items: center;
  }
`;

const SearchInputWrapper = styled.div`
  position: relative;
  display: flex;
  align-items: center;
  width: 200px;
  height: 32px;
  
  input {
    width: 100%;
    height: 100%;
    padding: 0 28px 0 28px;
    border: 1px solid var(--cogs-greyscale-grey4);
    border-radius: 4px;
    font-size: 14px;
    background: var(--cogs-greyscale-white);
    font-family: inherit;
    
    &:hover {
      border-color: var(--cogs-greyscale-grey5);
    }
    
    &:focus {
      outline: none;
      border-color: var(--cogs-brand-primary);
      box-shadow: 0 0 0 3px rgba(0, 112, 244, 0.1);
    }
    
    &::placeholder {
      color: var(--cogs-greyscale-grey6);
    }
  }
  
  .search-icon {
    position: absolute;
    left: 8px;
    top: 50%;
    transform: translateY(-50%);
    color: var(--cogs-greyscale-grey6);
    pointer-events: none;
    flex-shrink: 0;
  }
  
  .clear-btn {
    position: absolute;
    right: 6px;
    top: 50%;
    transform: translateY(-50%);
    background: none;
    border: none;
    color: var(--cogs-greyscale-grey6);
    cursor: pointer;
    padding: 4px;
    display: flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    
    &:hover {
      color: var(--cogs-greyscale-grey7);
    }
    
    &:active {
      color: var(--cogs-greyscale-grey8);
    }
  }
`;

const OWNER_FILTER_OPTIONS: { label: string; value: HomeOwnerFilter }[] = [
  { label: "All owners", value: "all" },
  { label: "My blueprints", value: "mine" },
  { label: "Recently deleted", value: "deleted" },
];

const formatHomeTime = (time: number) => dayjs(time).format("MMM D, YYYY h:mm A");

/** Name cell editor: Enter or blur saves, Escape cancels, an empty or unchanged name cancels. */
const InlineNameInput: FC<{
  initialName: string;
  onSave: (name: string) => void;
  onCancel: () => void;
}> = ({ initialName, onSave, onCancel }) => {
  const [value, setValue] = useState(initialName);
  const doneRef = useRef(false);

  const finish = (save: boolean) => {
    if (doneRef.current) return;
    doneRef.current = true;
    const next = value.trim();
    if (save && next && next !== initialName) onSave(next);
    else onCancel();
  };

  return (
    <input
      type="text"
      value={value}
      aria-label="Blueprint name"
      className="w-full min-w-0 rounded-md border border-border px-2 py-1 text-sm text-foreground"
      ref={(el) => {
        if (el && !doneRef.current && document.activeElement !== el) {
          el.focus();
          el.select();
        }
      }}
      onChange={(e) => setValue(e.target.value)}
      onBlur={() => finish(true)}
      onClick={(e) => e.stopPropagation()}
      onKeyDown={(e) => {
        e.stopPropagation();
        if (e.key === "Enter") finish(true);
        else if (e.key === "Escape") finish(false);
      }}
    />
  );
};

export const Home: FC = () => {
  const profileMap = useProfilesMap();
  const {
    blueprintService,
    showingDeleted,
    tableBlueprints,
    tableIsLoading,
    tableError,
    canEdit,
    activityCommentsGroupedByBlueprint,
    blueprintNameByExternalId,
    latestCommentTimeByBlueprint,
    sortField,
    sortDirection,
    currentPage,
    setCurrentPage,
    itemsPerPage,
    ownerFilter,
    searchQuery,
    collapsedActivityGroups,
    pendingDelete,
    setPendingDelete,
    requestBlueprintDelete,
    pendingPermanentDelete,
    setPendingPermanentDelete,
    requestPermanentDelete,
    restoreBlueprint,
    sortedAndPaginatedBlueprints,
    filteredBlueprintsCount,
    totalPages,
    createBlueprintMutation,
    handleSort,
    sortHeaderKeyDown,
    onNewBlueprint,
    onDelete,
    onDeletePermanently,
    onBlueprintClick,
    openActivityFromComment,
    blueprintRowKeyDown,
    scheduleBlueprintHoverPrefetch,
    cancelBlueprintHoverPrefetch,
    clearSearch,
    setSearchQueryAndResetPage,
    setOwnerFilterAndResetPage,
    setItemsPerPageAndResetPage,
    toggleActivityGroupCollapsed,
    acknowledgeComment,
  } = useHomeViewModel();
  const { user } = useServiceContext();
  const { canAdminister } = useAppRole();
  const pendingOps = useRecoilValue(pendingBlueprintOpsAtom);
  const toast = useOptionalToast();
  const showToast = (options: Parameters<NonNullable<typeof toast>["showToast"]>[0]) =>
    toast?.showToast(options);
  const [sharing, setSharing] = useState<BlueprintReference | null>(null);
  const [duplicating, setDuplicating] = useState<BlueprintReference | null>(null);
  const shareCapabilities = getShareCapabilities(sharing, blueprintService, canAdminister);
  const updateAccessMutation = useUpdateAccessMutation({
    onSuccess: () => {
      const sharedName = sharing?.name;
      setSharing(null);
      showToast({
        title: sharedName ? `Sharing updated for "${sharedName}"` : "Sharing updated",
        variant: "success",
      });
    },
  });
  const duplicateMutation = useDuplicateBlueprintMutation();
  const renameMutation = useRenameBlueprintMutation();
  const [renamingId, setRenamingId] = useState<string | null>(null);

  const runBlueprintAction = (id: BlueprintActionId, blueprint: BlueprintReference) => {
    if (id === "share") setSharing(blueprint);
    else if (id === "rename") setRenamingId(blueprint.externalId);
    else if (id === "duplicate") setDuplicating(blueprint);
    else if (id === "delete") requestBlueprintDelete(blueprint);
    else if (id === "restore") restoreBlueprint(blueprint);
    else if (id === "deletePermanently") requestPermanentDelete(blueprint);
  };

  const sortableHeaderClass = (field: HomeSortField) =>
    `sortable ${sortField === field ? `sorted-${sortDirection}` : ""}`;

  const renderBlueprints = () => {
    if (tableIsLoading) {
      return (
        <StatusMessage
          type="Loading"
          message={
            showingDeleted
              ? "One moment while we fetch recently deleted blueprints..."
              : "One moment while we fetch your blueprints..."
          }
        />
      );
    }

    if (tableError) {
      return (
        <StatusMessage
          type="Error"
          message={`Error loading ${showingDeleted ? "recently deleted blueprints" : "blueprints"}: ${tableError instanceof Error ? tableError.message : "Unknown error"}`}
        />
      );
    }

    if (!tableBlueprints || tableBlueprints.length === 0) {
      return (
        <StatusMessage
          type="Missing.Blueprints"
          message={
            showingDeleted
              ? "Nothing in Recently deleted. Deleted blueprints stay here until they are deleted permanently."
              : "You have no blueprints yet! Click the 'New Blueprint' button to start."
          }
        />
      );
    }

    return (
      <>
        <BlueprintTable className="table-fixed">
          <colgroup>
            <col />
            <col className="w-[22%]" />
            <col className="w-[18%]" />
            <col className="w-[12%]" />
            <col className="w-[120px]" />
          </colgroup>
          <thead>
            <tr>
              <th
                className={sortableHeaderClass("name")}
                onClick={() => handleSort("name")}
                onKeyDown={sortHeaderKeyDown("name")}
              >
                Name
              </th>
              <th
                className={sortableHeaderClass("owner")}
                onClick={() => handleSort("owner")}
                onKeyDown={sortHeaderKeyDown("owner")}
              >
                Owned by
              </th>
              {showingDeleted ? (
                <>
                  <th
                    className={sortableHeaderClass("deletedAt")}
                    onClick={() => handleSort("deletedAt")}
                    onKeyDown={sortHeaderKeyDown("deletedAt")}
                  >
                    Deleted
                  </th>
                  <th
                    className={sortableHeaderClass("deletedBy")}
                    onClick={() => handleSort("deletedBy")}
                    onKeyDown={sortHeaderKeyDown("deletedBy")}
                  >
                    Deleted by
                  </th>
                </>
              ) : (
                <>
                  <th
                    className={sortableHeaderClass("lastOpened")}
                    onClick={() => handleSort("lastOpened")}
                    onKeyDown={sortHeaderKeyDown("lastOpened")}
                  >
                    Last edited
                  </th>
                  <th
                    className={sortableHeaderClass("accessType")}
                    onClick={() => handleSort("accessType")}
                    onKeyDown={sortHeaderKeyDown("accessType")}
                  >
                    Access
                  </th>
                </>
              )}
              <th aria-label="actions">Actions</th>
            </tr>
          </thead>
          <tbody>
            {sortedAndPaginatedBlueprints.map((blueprint) => {
              const accessRights = blueprintService?.getAccessRights(blueprint);
              const hasAccess = accessRights !== "NONE";
              const isDuplicating = pendingOps.duplicating.includes(blueprint.externalId);
              const latestCommentAt = latestCommentTimeByBlueprint.get(blueprint.externalId);
              const lastSeenBp = getBlueprintCommentsLastSeen(blueprint.externalId);
              const showUnreadCommentDot =
                !showingDeleted &&
                latestCommentAt != null &&
                (lastSeenBp == null || latestCommentAt > lastSeenBp);
              const opensBlueprint = !showingDeleted && hasAccess && !isDuplicating;

              return (
                <tr
                  key={blueprint.externalId}
                  className={cn(
                    "blueprint-row",
                    showingDeleted
                      ? "!cursor-default"
                      : !hasAccess
                        ? "opacity-50 !cursor-default"
                        : isDuplicating && "opacity-70 !cursor-default"
                  )}
                  onMouseEnter={() => {
                    if (!opensBlueprint) return;
                    scheduleBlueprintHoverPrefetch(blueprint.externalId);
                  }}
                  onMouseLeave={cancelBlueprintHoverPrefetch}
                  onClick={() => {
                    if (opensBlueprint) onBlueprintClick(blueprint);
                  }}
                  onKeyDown={opensBlueprint ? blueprintRowKeyDown(blueprint, hasAccess) : undefined}
                  tabIndex={opensBlueprint ? 0 : -1}
                  title={
                    showingDeleted
                      ? "Restore this blueprint to open it"
                      : !hasAccess
                        ? "You do not have access to this blueprint"
                        : isDuplicating
                          ? "Duplicating…"
                          : ""
                  }
                >
                  <td>
                    <span className="flex w-full min-w-0 items-center gap-2">
                      {showUnreadCommentDot ? (
                        <span
                          className="inline-block h-2 w-2 shrink-0 rounded-full bg-emerald-600"
                          title="Unread comments"
                          aria-hidden
                        />
                      ) : null}
                      {renamingId === blueprint.externalId ? (
                        <InlineNameInput
                          initialName={blueprint.name || "Untitled Blueprint"}
                          onSave={(name) => {
                            setRenamingId(null);
                            renameMutation.mutate({ externalId: blueprint.externalId, name });
                          }}
                          onCancel={() => setRenamingId(null)}
                        />
                      ) : (
                        <span className="truncate" title={blueprint.name || "Untitled Blueprint"}>
                          {blueprint.name || "Untitled Blueprint"}
                        </span>
                      )}
                      {isDuplicating && (
                        <span className="shrink-0 text-xs text-muted-foreground font-medium">
                          Duplicating…
                        </span>
                      )}
                    </span>
                    {!hasAccess && (
                      <span
                        style={{
                          marginLeft: "8px",
                          color: "var(--cogs-greyscale-grey6)",
                          fontSize: "12px",
                        }}
                      >
                        🔒 No Access
                      </span>
                    )}
                  </td>
                  <td className="truncate" title={blueprint.createdBy?.email || "Unknown"}>
                    {blueprint.createdBy?.email || "Unknown"}
                  </td>
                  {showingDeleted ? (
                    <>
                      <td>{blueprint.deletedAt ? formatHomeTime(blueprint.deletedAt) : "—"}</td>
                      <td className="truncate" title={blueprint.deletedBy?.email || "Unknown"}>
                        {blueprint.deletedBy?.email || "Unknown"}
                      </td>
                    </>
                  ) : (
                    <>
                      <td>{blueprint.lastOpened ? formatHomeTime(blueprint.lastOpened) : "—"}</td>
                      <td>
                        <span
                          className={cn(
                            "ml-2 inline-flex rounded-md px-2 py-0.5 text-xs font-medium",
                            resolveVisibility(blueprint) === "PUBLIC"
                              ? "bg-blue-50 text-blue-700"
                              : "bg-gray-100 text-gray-600"
                          )}
                        >
                          {visibilityLabel(resolveVisibility(blueprint))}
                        </span>
                      </td>
                    </>
                  )}
                  <td
                    onClick={(e) => e.stopPropagation()}
                    onKeyDown={(e) => e.stopPropagation()}
                    className="whitespace-nowrap"
                  >
                    {(() => {
                      const { buttons, menuItems } = getVisibleBlueprintActions(
                        getBlueprintActionAvailability(blueprint, blueprintService, {
                          canEdit,
                          canAdminister,
                          place: "home",
                        }),
                        "home"
                      );
                      if (buttons.length === 0 && menuItems.length === 0) return null;
                      const disabledReasons = getBlueprintActionDisabledReasons(
                        blueprint,
                        blueprintService,
                        { canAdminister }
                      );
                      const itemClass =
                        "!text-gray-900 focus:!text-gray-900 data-[highlighted]:!text-gray-900";
                      const deleteItemClass =
                        "!text-red-600 focus:!text-red-600 data-[highlighted]:!text-red-600";
                      return (
                        <span className="inline-flex items-center gap-1">
                          {buttons.map((action) => (
                            <DisabledReasonTooltip
                              key={action.id}
                              reason={isDuplicating ? "Duplicating…" : undefined}
                            >
                              {isDuplicating ? (
                                <Button type="ghost" aria-label={action.label} disabled>
                                  <action.icon className="size-4" aria-hidden />
                                </Button>
                              ) : (
                                <Tooltip content={action.label}>
                                  <Button
                                    type="ghost"
                                    aria-label={action.label}
                                    onClick={() => runBlueprintAction(action.id, blueprint)}
                                  >
                                    <action.icon className="size-4" aria-hidden />
                                  </Button>
                                </Tooltip>
                              )}
                            </DisabledReasonTooltip>
                          ))}
                          {menuItems.length > 0 &&
                            (isDuplicating ? (
                              <DisabledReasonTooltip reason="Duplicating…">
                                <Button type="ghost" aria-label="More actions" disabled>
                                  <IconDots className="size-4" aria-hidden />
                                </Button>
                              </DisabledReasonTooltip>
                            ) : (
                              <DropdownMenu modal={false}>
                                <Tooltip content="More actions">
                                  <span className="inline-flex">
                                    <DropdownMenuTrigger asChild>
                                      <Button type="ghost" aria-label="More actions">
                                        <IconDots className="size-4" aria-hidden />
                                      </Button>
                                    </DropdownMenuTrigger>
                                  </span>
                                </Tooltip>
                                <DropdownMenuContent
                                  align="end"
                                  onCloseAutoFocus={(e) => {
                                    // The rename input takes focus; returning it to the trigger would blur it.
                                    if (renamingId === blueprint.externalId) e.preventDefault();
                                  }}
                                >
                                  {menuItems.map((action, index) => (
                                    <Fragment key={action.id}>
                                      {separatorBeforeMenuItem(action, index) && (
                                        <DropdownMenuSeparator />
                                      )}
                                      <DisabledReasonTooltip
                                        reason={disabledReasons[action.id]}
                                        className="block"
                                      >
                                        <DropdownMenuItem
                                          className={
                                            action.destructive ? deleteItemClass : itemClass
                                          }
                                          disabled={Boolean(disabledReasons[action.id])}
                                          onSelect={() => runBlueprintAction(action.id, blueprint)}
                                        >
                                          <action.icon
                                            className={
                                              action.destructive ? "text-red-600" : undefined
                                            }
                                            aria-hidden
                                          />
                                          {action.label}
                                        </DropdownMenuItem>
                                      </DisabledReasonTooltip>
                                    </Fragment>
                                  ))}
                                </DropdownMenuContent>
                              </DropdownMenu>
                            ))}
                        </span>
                      );
                    })()}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </BlueprintTable>

        {totalPages > 1 && (
          <PaginationWrapper>
            <div className="pagination-info">
              Showing {(currentPage - 1) * itemsPerPage + 1} to{" "}
              {Math.min(currentPage * itemsPerPage, filteredBlueprintsCount)} of{" "}
              {filteredBlueprintsCount} blueprints
              {tableBlueprints &&
                filteredBlueprintsCount < tableBlueprints.length &&
                ` (filtered from ${tableBlueprints.length} total)`}
            </div>
            <div className="pagination-controls">
              <Select
                value={{ label: `${itemsPerPage} per page`, value: itemsPerPage }}
                options={[
                  { label: "10 per page", value: 10 },
                  { label: "20 per page", value: 20 },
                  { label: "50 per page", value: 50 },
                  { label: "100 per page", value: 100 },
                ]}
                onChange={(option: { value: number }) => {
                  setItemsPerPageAndResetPage(option.value);
                }}
                width={140}
              />
              <Tooltip content="Previous page">
                <Button
                  type="ghost"
                  icon="ChevronLeft"
                  aria-label="Previous page"
                  disabled={currentPage === 1}
                  onClick={() => setCurrentPage(currentPage - 1)}
                />
              </Tooltip>
              <span>
                Page {currentPage} of {totalPages}
              </span>
              <Tooltip content="Next page">
                <Button
                  type="ghost"
                  icon="ChevronRight"
                  aria-label="Next page"
                  disabled={currentPage === totalPages}
                  onClick={() => setCurrentPage(currentPage + 1)}
                />
              </Tooltip>
            </div>
          </PaginationWrapper>
        )}
      </>
    );
  };

  return (
    <PageWrapper>
      {sharing ? (
        <BlueprintShareModal
          visible={sharing !== null}
          blueprint={sharing}
          ownerEmail={sharing?.createdBy?.email}
          isSaving={updateAccessMutation.isPending}
          canManageVisibility={shareCapabilities.canManageVisibility}
          canRemovePeople={shareCapabilities.canRemovePeople}
          canAddPeople={shareCapabilities.canAddPeople}
          onCancel={() => !updateAccessMutation.isPending && setSharing(null)}
          onBlueprintChange={setSharing}
          onSave={(next) =>
            updateAccessMutation.mutate({
              externalId: next.externalId,
              accessRights: next.accessRights,
              accessType: resolveVisibility(next),
            })
          }
        />
      ) : null}
      {duplicating ? (
        <DuplicateBlueprintModal
          source={duplicating}
          ownerEmail={user?.email}
          isDuplicating={false}
          onCancel={() => setDuplicating(null)}
          onDuplicate={(options) => {
            if (!duplicating) return;
            const sourceExternalId = duplicating.externalId;
            setDuplicating(null);
            duplicateMutation.mutate({
              sourceExternalId,
              copyExternalId: uuid(),
              ...options,
            });
          }}
        />
      ) : null}
      <DeleteBlueprintModal
        name={pendingDelete ? pendingDelete.name : null}
        isDeleting={false}
        onCancel={() => setPendingDelete(null)}
        onConfirm={() => {
          onDelete();
        }}
      />
      <DeleteBlueprintModal
        variant="permanent"
        name={pendingPermanentDelete ? pendingPermanentDelete.name : null}
        isDeleting={false}
        onCancel={() => setPendingPermanentDelete(null)}
        onConfirm={onDeletePermanently}
      />
      <div className="mx-auto grid min-h-0 w-full max-w-[1600px] grid-cols-1 gap-y-6 pb-8 pt-8 lg:grid-cols-[minmax(0,1fr)_auto] lg:grid-rows-[auto_auto_minmax(0,1fr)] lg:gap-x-0 lg:gap-y-0 lg:pt-0">
        <div className="flex flex-col gap-4 pb-4 px-6 lg:col-start-1 lg:row-start-1 lg:pt-8">
          <div className="flex flex-wrap items-center justify-between gap-4">
            <h1 className="text-xl font-semibold text-foreground">Blueprints</h1>
            <Flex gap={12} alignItems="center" style={{ flexWrap: "wrap" }}>
              <SearchInputWrapper>
                <IconSearch className="search-icon" size={14} />
                <input
                  type="text"
                  placeholder="Search blueprints..."
                  value={searchQuery}
                  onChange={(e) => setSearchQueryAndResetPage(e.currentTarget.value)}
                  aria-label="Search blueprints"
                />
                {searchQuery && (
                  <Tooltip content="Clear search">
                    <button
                      type="button"
                      className="clear-btn"
                      onClick={clearSearch}
                      aria-label="Clear search"
                    >
                      <IconX size={14} />
                    </button>
                  </Tooltip>
                )}
              </SearchInputWrapper>
              <Select
                className="home-toolbar-select"
                value={
                  OWNER_FILTER_OPTIONS.find((option) => option.value === ownerFilter) ??
                  OWNER_FILTER_OPTIONS[0]
                }
                options={OWNER_FILTER_OPTIONS}
                onChange={(option: { value: HomeOwnerFilter }) => {
                  setOwnerFilterAndResetPage(option.value);
                }}
                width={160}
              />
              {canEdit && (
                <Button
                  icon="Add"
                  loading={createBlueprintMutation.isPending}
                  busyLabel="Creating blueprint…"
                  type="primary"
                  onClick={onNewBlueprint}
                >
                  New Blueprint
                </Button>
              )}
            </Flex>
          </div>
        </div>

        <div className="min-h-0 min-w-0 px-6 lg:col-start-1 lg:row-start-3">
          {renderBlueprints()}
        </div>

        <aside
          className="min-h-0 w-full shrink-0 overflow-hidden bg-muted/30 lg:col-start-2 lg:row-start-2 lg:row-span-2 lg:h-full lg:min-h-0 lg:w-[400px] lg:self-start lg:sticky lg:top-16 lg:max-h-[calc(100vh-4rem)] lg:border-l lg:border-border"
          style={{
            display: "grid",
            gridTemplateRows: "auto minmax(0, 1fr)",
          }}
          aria-label="Comment activity"
        >
          <div className="flex shrink-0 items-center border-b-2 border-[var(--cogs-greyscale-grey4)] px-4 py-2 text-sm font-semibold text-foreground lg:px-6">
            Recent comments
          </div>
          <div
            style={{
              overflowY: "auto",
              overscrollBehaviorY: "contain",
              WebkitOverflowScrolling: "touch",
            }}
          >
            {activityCommentsGroupedByBlueprint.length === 0 ? (
              <div className="px-3 py-6 text-sm text-muted-foreground">
                No recent comments in the last 90 days.
              </div>
            ) : (
              activityCommentsGroupedByBlueprint.map(({ blueprintExternalId, comments }) => {
                const bpTitle = blueprintNameByExternalId.get(blueprintExternalId) ?? "Blueprint";
                const collapsed = collapsedActivityGroups.has(blueprintExternalId);
                return (
                  <section
                    key={blueprintExternalId}
                    className="border-b border-border last:border-b-0"
                  >
                    <div className="flex flex-col gap-1 bg-muted/70 px-3 py-2">
                      <div className="flex items-center gap-1">
                        <button
                          type="button"
                          className="flex h-8 w-8 shrink-0 items-center justify-center rounded text-muted-foreground hover:bg-muted"
                          aria-expanded={!collapsed}
                          aria-label={collapsed ? "Expand comment group" : "Collapse comment group"}
                          onClick={() => toggleActivityGroupCollapsed(blueprintExternalId)}
                        >
                          {collapsed ? (
                            <IconChevronRight className="size-4" aria-hidden />
                          ) : (
                            <IconChevronDown className="size-4" aria-hidden />
                          )}
                        </button>
                        <span
                          className="block min-w-0 flex-1 truncate text-sm font-semibold leading-none text-foreground"
                          title={bpTitle}
                        >
                          {bpTitle}
                        </span>
                      </div>
                      {comments.length > 1 ? (
                        <span className="block pl-9 text-xs leading-none text-muted-foreground">
                          {comments.length} comments
                        </span>
                      ) : null}
                    </div>
                    {!collapsed && (
                      <div className="divide-y divide-border bg-background">
                        {comments.map((c) => {
                          const activitySince = getActivityLastChecked();
                          const isUnread = new Date(c.createdAt).getTime() > activitySince;
                          const isAcknowledged = isCommentAcknowledged(c.externalId);
                          const showHighlight = isUnread && !isAcknowledged;
                          return (
                            <div
                              key={c.externalId}
                              className={cn(
                                "group flex w-full items-stretch text-sm transition-colors hover:bg-muted/60",
                                showHighlight && "border-l-4 border-l-emerald-600 bg-emerald-50/80"
                              )}
                            >
                              <button
                                type="button"
                                className={cn(
                                  "flex min-w-0 flex-1 flex-col gap-0.5 px-3 py-2.5 text-left",
                                  showHighlight && "pl-2"
                                )}
                                onClick={() => openActivityFromComment(c)}
                              >
                                <span
                                  className="truncate font-medium text-foreground"
                                  title={c.authorEmail}
                                >
                                  {resolveProfileDisplayName(c.authorEmail, profileMap)}
                                </span>
                                <span className="line-clamp-2 text-muted-foreground">
                                  {renderCommentText(c.text, profileMap)}
                                </span>
                                <span className="text-xs text-muted-foreground">
                                  {new Date(c.createdAt).toLocaleString()}
                                </span>
                              </button>
                              <div className="flex shrink-0 flex-col items-center justify-start pt-2 pr-2">
                                {isAcknowledged ? (
                                  <span
                                    className="flex size-8 items-center justify-center"
                                    title="Acknowledged"
                                    aria-label="Acknowledged"
                                  >
                                    <IconCheck
                                      className="size-4 shrink-0 text-muted-foreground"
                                      aria-hidden
                                    />
                                  </span>
                                ) : (
                                  <Tooltip content="Mark as acknowledged">
                                    <button
                                      type="button"
                                      className={cn(
                                        "flex size-8 shrink-0 items-center justify-center rounded-md text-muted-foreground",
                                        "opacity-0 transition-opacity hover:bg-muted hover:text-foreground focus-visible:opacity-100 group-hover:opacity-100"
                                      )}
                                      aria-label="Mark as acknowledged"
                                      title="Mark as acknowledged"
                                      onClick={(e) => {
                                        e.preventDefault();
                                        e.stopPropagation();
                                        acknowledgeComment(c.externalId);
                                      }}
                                    >
                                      <IconCheck className="size-4" aria-hidden />
                                    </button>
                                  </Tooltip>
                                )}
                              </div>
                            </div>
                          );
                        })}
                      </div>
                    )}
                  </section>
                );
              })
            )}
          </div>
        </aside>
      </div>
    </PageWrapper>
  );
};
