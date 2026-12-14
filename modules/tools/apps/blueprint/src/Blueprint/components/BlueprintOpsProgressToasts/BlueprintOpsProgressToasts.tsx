import {
  type DeleteMutationContext,
  deleteBlueprintMutationKey,
} from "@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation";
import { deleteBlueprintPermanentlyMutationKey } from "@/Blueprint/hooks/useMutation/useDeleteBlueprintPermanentlyMutation";
import {
  type DuplicateBlueprintParams,
  duplicateBlueprintMutationKey,
} from "@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useMutationState } from "@tanstack/react-query";
import { useEffect } from "react";

export function progressToastTitle(verb: string, names: (string | undefined)[]): string | null {
  if (names.length === 0) return null;
  if (names.length === 1) {
    return names[0] ? `${verb} "${names[0]}"…` : `${verb} blueprint…`;
  }
  return `${verb} ${names.length} blueprints…`;
}

function useProgressToast(dedupeKey: string, title: string | null) {
  const toast = useOptionalToast();
  useEffect(() => {
    if (!toast || !title) return;
    const id = toast.showToast({
      title,
      variant: "info",
      duration: 0,
      dismissible: false,
      dedupeKey,
    });
    return () => toast.hideToast(id);
  }, [toast, dedupeKey, title]);
}

/**
 * One progress toast per kind of in-flight blueprint operation, read from the mutation cache so
 * it lasts exactly as long as the operations do, whichever page started them.
 */
export function BlueprintOpsProgressToasts() {
  const deletingNames = useMutationState({
    filters: { mutationKey: deleteBlueprintMutationKey, status: "pending" },
    select: (mutation) => (mutation.state.context as DeleteMutationContext | undefined)?.name,
  });
  const duplicatingNames = useMutationState({
    filters: { mutationKey: duplicateBlueprintMutationKey, status: "pending" },
    select: (mutation) => (mutation.state.variables as DuplicateBlueprintParams | undefined)?.name,
  });
  const permanentlyDeletingNames = useMutationState({
    filters: { mutationKey: deleteBlueprintPermanentlyMutationKey, status: "pending" },
    select: (mutation) => (mutation.state.context as DeleteMutationContext | undefined)?.name,
  });

  useProgressToast("blueprint-delete-progress", progressToastTitle("Deleting", deletingNames));
  useProgressToast(
    "blueprint-delete-permanently-progress",
    progressToastTitle("Permanently deleting", permanentlyDeletingNames)
  );
  useProgressToast(
    "blueprint-duplicate-progress",
    progressToastTitle("Duplicating", duplicatingNames)
  );

  return null;
}
