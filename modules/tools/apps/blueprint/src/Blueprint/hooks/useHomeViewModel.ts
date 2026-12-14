import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import useCreateBlueprintMutation from "@/Blueprint/hooks/useMutation/useCreateBlueprintMutation";
import useDeleteBlueprintMutation from "@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation";
import { useDeleteBlueprintPermanentlyMutation } from "@/Blueprint/hooks/useMutation/useDeleteBlueprintPermanentlyMutation";
import { useRestoreBlueprintMutation } from "@/Blueprint/hooks/useMutation/useRestoreBlueprintMutation";
import { useFetchBlueprintDefinitionName } from "@/Blueprint/hooks/useQuery/useFetchBlueprintDefinitionQuery";
import useListBlueprintsQuery from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { useListDeletedBlueprints } from "@/Blueprint/hooks/useQuery/useListDeletedBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintComment, BlueprintReference } from "@/Blueprint/typings";
import { resolveVisibility } from "@/Blueprint/utils/resolve-visibility";
import { useNavigation } from "@/contexts/NavigationContext";
import { useActivityFeedQuery } from "@/hooks/useQuery/useActivityFeedQuery";
import {
  BLUEPRINT_LEVEL_COMMENT_MAP_KEY,
  PENDING_COMMENT_SHAPE_SESSION_KEY,
  markActivityChecked,
  markCommentAcknowledged,
} from "@/utils/commentReadState";
import { useQueryClient } from "@tanstack/react-query";
import type { KeyboardEvent } from "react";
import { useCallback, useMemo, useState } from "react";

export type HomeSortField =
  | "name"
  | "owner"
  | "lastOpened"
  | "accessType"
  | "deletedAt"
  | "deletedBy";
export type HomeSortDirection = "asc" | "desc";
/** "deleted" lists Recently deleted instead of the blueprints. */
export type HomeOwnerFilter = "all" | "mine" | "deleted";

/** Snapshot of the blueprint targeted by the delete confirmation dialog. */
export type PendingBlueprintDelete = { id: string; name: string };

const DELETED_ONLY_SORT_FIELDS: readonly HomeSortField[] = ["deletedAt", "deletedBy"];

export function useHomeViewModel() {
  const { blueprintService, user } = useServiceContext();
  const { data: blueprints, isLoading, error } = useListBlueprintsQuery();
  const { canEdit } = useAppRole();
  const [ownerFilter, setOwnerFilter] = useState<HomeOwnerFilter>("all");
  const showingDeleted = ownerFilter === "deleted";
  const deletedQuery = useListDeletedBlueprints(showingDeleted);

  const blueprintIdsForFeed = useMemo(
    () => blueprints?.map((b) => b.externalId) ?? [],
    [blueprints]
  );
  const { data: activityCommentsForDots } = useActivityFeedQuery(
    blueprintIdsForFeed,
    Boolean(blueprints?.length)
  );
  const sortedActivityComments = useMemo(() => {
    // A cached feed can still hold comments of a blueprint deleted since it was fetched.
    const listed = new Set(blueprintIdsForFeed);
    const list = (activityCommentsForDots ?? []).filter((c) => listed.has(c.blueprintExternalId));
    list.sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
    return list;
  }, [activityCommentsForDots, blueprintIdsForFeed]);

  const filteredActivityComments = useMemo(() => {
    const u = user?.email?.toLowerCase() ?? "";
    return sortedActivityComments.filter((c) => {
      const mentionsMe =
        u.length > 0 && (c.mentionedEmails ?? []).some((m) => m.toLowerCase() === u);
      const bpOwner = blueprints?.find((b) => b.externalId === c.blueprintExternalId)?.createdBy
        ?.email;
      const isMine =
        bpOwner != null &&
        user?.email != null &&
        bpOwner.toLowerCase() === user.email.toLowerCase();
      return mentionsMe || isMine;
    });
  }, [sortedActivityComments, user?.email, blueprints]);

  /** Same 50-comment cap as before, grouped by blueprint (groups ordered by most recent activity). */
  const activityCommentsGroupedByBlueprint = useMemo(() => {
    const slice = filteredActivityComments.slice(0, 50);
    const byBp = new Map<string, BlueprintComment[]>();
    for (const c of slice) {
      const arr = byBp.get(c.blueprintExternalId) ?? [];
      arr.push(c);
      byBp.set(c.blueprintExternalId, arr);
    }
    const groups = [...byBp.entries()].map(([blueprintExternalId, comments]) => ({
      blueprintExternalId,
      comments,
      latestAt: Math.max(...comments.map((x) => new Date(x.createdAt).getTime())),
    }));
    groups.sort((a, b) => b.latestAt - a.latestAt);
    return groups;
  }, [filteredActivityComments]);

  const blueprintNameByExternalId = useMemo(() => {
    const m = new Map<string, string>();
    for (const b of blueprints ?? []) {
      m.set(b.externalId, b.name || "Untitled Blueprint");
    }
    return m;
  }, [blueprints]);
  const latestCommentTimeByBlueprint = useMemo(() => {
    const m = new Map<string, number>();
    for (const c of activityCommentsForDots ?? []) {
      const t = new Date(c.createdAt).getTime();
      const prev = m.get(c.blueprintExternalId) ?? 0;
      if (t > prev) m.set(c.blueprintExternalId, t);
    }
    return m;
  }, [activityCommentsForDots]);

  const queryClient = useQueryClient();
  const { navigate } = useNavigation();
  const deleteBlueprintMutation = useDeleteBlueprintMutation();
  const createBlueprintMutation = useCreateBlueprintMutation();
  const restoreBlueprintMutation = useRestoreBlueprintMutation();
  const deletePermanentlyMutation = useDeleteBlueprintPermanentlyMutation();

  const [sortField, setSortField] = useState<HomeSortField>("lastOpened");
  const [sortDirection, setSortDirection] = useState<HomeSortDirection>("desc");
  const [currentPage, setCurrentPage] = useState(1);
  const [itemsPerPage, setItemsPerPage] = useState(20);
  const [searchQuery, setSearchQuery] = useState("");
  const [collapsedActivityGroups, setCollapsedActivityGroups] = useState<Set<string>>(new Set());
  const [pendingDelete, setPendingDelete] = useState<PendingBlueprintDelete | null>(null);
  const [pendingPermanentDelete, setPendingPermanentDelete] =
    useState<PendingBlueprintDelete | null>(null);

  /** What the table lists: the blueprints, or Recently deleted. */
  const tableBlueprints = showingDeleted ? deletedQuery.data : blueprints;
  const tableIsLoading = showingDeleted ? deletedQuery.isLoading : isLoading;
  const tableError = showingDeleted ? deletedQuery.error : error;
  /** Bumps after marking a comment acknowledged so `isCommentAcknowledged` re-reads from localStorage. */
  const [, setCommentAckVersion] = useState(0);
  /**
   * Hover prefetch disabled: a full `load()` fires ~7+ DMS list calls per hover. Fix 1 (retry: 0 +
   * in-flight guard) stopped 429 retry storms but each hover still triggered a full load. The
   * blueprint page also uses `refetchOnMount: "always"`, so prefetch does not skip the open-time
   * refetch — hover only added rate-limit pressure without improving open time.
   */
  const scheduleBlueprintHoverPrefetch = useCallback((_id: string) => {
    /* intentional no-op */
  }, []);

  const cancelBlueprintHoverPrefetch = useCallback(() => {
    /* intentional no-op */
  }, []);

  const blueprintsAfterFilters = useMemo(() => {
    if (!tableBlueprints) return [];
    let filtered = tableBlueprints;

    if (ownerFilter === "mine") {
      if (!user?.email) {
        return [];
      }
      filtered = filtered.filter((bp) => bp.createdBy?.email === user.email);
    }

    if (searchQuery.trim()) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter((bp) => (bp.name || "").toLowerCase().includes(query));
    }

    return filtered;
  }, [tableBlueprints, ownerFilter, user?.email, searchQuery]);

  const sortedAndPaginatedBlueprints = useMemo(() => {
    if (!tableBlueprints) return [];

    const filtered = blueprintsAfterFilters;

    const sorted = [...filtered].sort((a, b) => {
      let aValue: string | number;
      let bValue: string | number;

      switch (sortField) {
        case "name":
          aValue = a.name || "";
          bValue = b.name || "";
          break;
        case "owner":
          aValue = a.createdBy?.email || "";
          bValue = b.createdBy?.email || "";
          break;
        case "lastOpened":
          aValue = a.lastOpened;
          bValue = b.lastOpened;
          break;
        case "accessType":
          aValue = resolveVisibility(a);
          bValue = resolveVisibility(b);
          break;
        case "deletedAt":
          aValue = a.deletedAt ?? 0;
          bValue = b.deletedAt ?? 0;
          break;
        case "deletedBy":
          aValue = a.deletedBy?.email || "";
          bValue = b.deletedBy?.email || "";
          break;
        default:
          return 0;
      }

      if (aValue < bValue) return sortDirection === "asc" ? -1 : 1;
      if (aValue > bValue) return sortDirection === "asc" ? 1 : -1;
      // Equal keys (e.g. never-edited blueprints) must not swap places between refetches.
      return a.externalId < b.externalId ? -1 : a.externalId > b.externalId ? 1 : 0;
    });

    const startIndex = (currentPage - 1) * itemsPerPage;
    const endIndex = startIndex + itemsPerPage;
    return sorted.slice(startIndex, endIndex);
  }, [
    tableBlueprints,
    blueprintsAfterFilters,
    sortField,
    sortDirection,
    currentPage,
    itemsPerPage,
  ]);

  const filteredBlueprintsCount = blueprintsAfterFilters.length;

  const totalPages = useMemo(() => {
    return Math.ceil(filteredBlueprintsCount / itemsPerPage);
  }, [filteredBlueprintsCount, itemsPerPage]);

  const handleSort = (field: HomeSortField) => {
    if (sortField === field) {
      setSortDirection(sortDirection === "asc" ? "desc" : "asc");
    } else {
      setSortField(field);
      setSortDirection("asc");
    }
    setCurrentPage(1);
  };

  const sortHeaderKeyDown = (field: HomeSortField) => (e: KeyboardEvent<HTMLTableCellElement>) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      handleSort(field);
    }
  };

  const onNewBlueprint = async () => {
    if (createBlueprintMutation.isPending) return;
    const newBlueprint = await createBlueprintMutation.mutateAsync();

    queryClient.invalidateQueries({
      queryKey: [useFetchBlueprintDefinitionName, newBlueprint.externalId],
    });
    navigate("blueprint", { blueprintId: newBlueprint.externalId });
  };

  const requestBlueprintDelete = useCallback((blueprint: BlueprintReference) => {
    setPendingDelete({
      id: blueprint.externalId,
      name: blueprint.name?.trim() || "Untitled Blueprint",
    });
  }, []);

  const onDelete = () => {
    if (!pendingDelete) return;
    const { id } = pendingDelete;
    setPendingDelete(null);
    deleteBlueprintMutation.mutate(id);
  };

  const restoreBlueprint = (blueprint: BlueprintReference) => {
    restoreBlueprintMutation.mutate(blueprint);
  };

  const requestPermanentDelete = useCallback((blueprint: BlueprintReference) => {
    setPendingPermanentDelete({
      id: blueprint.externalId,
      name: blueprint.name?.trim() || "Untitled Blueprint",
    });
  }, []);

  const onDeletePermanently = () => {
    if (!pendingPermanentDelete) return;
    const { id } = pendingPermanentDelete;
    setPendingPermanentDelete(null);
    deletePermanentlyMutation.mutate(id);
  };

  const onBlueprintClick = (blueprint: BlueprintReference) => {
    queryClient.invalidateQueries({
      queryKey: [useFetchBlueprintDefinitionName, blueprint.externalId],
    });
    navigate("blueprint", { blueprintId: blueprint.externalId });
  };

  const openActivityFromComment = useCallback(
    (c: BlueprintComment) => {
      sessionStorage.setItem(
        PENDING_COMMENT_SHAPE_SESSION_KEY,
        c.shapeId ?? BLUEPRINT_LEVEL_COMMENT_MAP_KEY
      );
      markActivityChecked();
      navigate("blueprint", { blueprintId: c.blueprintExternalId });
    },
    [navigate]
  );

  const blueprintRowKeyDown =
    (blueprint: BlueprintReference, hasAccess: boolean) =>
    (e: KeyboardEvent<HTMLTableRowElement>) => {
      if (!hasAccess) return;
      if (e.key === "Enter" || e.key === " ") {
        e.preventDefault();
        onBlueprintClick(blueprint);
      }
    };

  const clearSearch = () => {
    setSearchQuery("");
    setCurrentPage(1);
  };

  const setSearchQueryAndResetPage = (value: string) => {
    setSearchQuery(value);
    setCurrentPage(1);
  };

  const setOwnerFilterAndResetPage = (value: HomeOwnerFilter) => {
    if (value === "deleted" && !showingDeleted) {
      setSortField("deletedAt");
      setSortDirection("desc");
    } else if (value !== "deleted" && DELETED_ONLY_SORT_FIELDS.includes(sortField)) {
      setSortField("lastOpened");
      setSortDirection("desc");
    }
    setOwnerFilter(value);
    setCurrentPage(1);
  };

  const setItemsPerPageAndResetPage = (value: number) => {
    setItemsPerPage(value);
    setCurrentPage(1);
  };

  const toggleActivityGroupCollapsed = (blueprintExternalId: string) => {
    setCollapsedActivityGroups((prev) => {
      const next = new Set(prev);
      if (next.has(blueprintExternalId)) next.delete(blueprintExternalId);
      else next.add(blueprintExternalId);
      return next;
    });
  };

  const acknowledgeComment = (commentExternalId: string) => {
    markCommentAcknowledged(commentExternalId);
    setCommentAckVersion((v) => v + 1);
  };

  return {
    blueprintService,
    blueprints,
    isLoading,
    error,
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
    deleteBlueprintMutation,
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
  };
}
