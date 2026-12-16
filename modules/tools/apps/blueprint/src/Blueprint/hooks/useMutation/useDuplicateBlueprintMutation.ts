import { requireBlueprintService } from "@/Blueprint/hooks/useQuery/queryUtils";
import {
  forgetCreatedBlueprint,
  rememberCreatedBlueprint,
  useListBlueprintsName,
} from "@/Blueprint/hooks/useQuery/useListBlueprintsQuery";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import { pendingBlueprintOpsAtom } from "@/Blueprint/state";
import type { AccessRight, AccessType, BlueprintReference } from "@/Blueprint/typings";
import { useOptionalToast } from "@/components/Toast/ToastProvider";
import { useNavigation } from "@/contexts/NavigationContext";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useSetRecoilState } from "recoil";

export type DuplicateBlueprintParams = {
  sourceExternalId: string;
  copyExternalId: string;
  name: string;
  visibility: AccessType;
  accessRights: AccessRight[];
};

export const duplicateBlueprintMutationKey = ["duplicateBlueprint"] as const;

export const useDuplicateBlueprintMutation = () => {
  const { blueprintService, user } = useServiceContext();
  const queryClient = useQueryClient();
  const toastContext = useOptionalToast();
  const { navigate } = useNavigation();
  const setPendingOps = useSetRecoilState(pendingBlueprintOpsAtom);

  return useMutation<BlueprintReference, Error, DuplicateBlueprintParams>({
    mutationKey: duplicateBlueprintMutationKey,
    mutationFn: async ({ sourceExternalId, copyExternalId, name, visibility, accessRights }) => {
      const svc = requireBlueprintService(blueprintService);
      if (!svc.duplicate) throw new Error("Duplicating blueprints isn't available");
      return svc.duplicate(sourceExternalId, {
        name,
        visibility,
        accessRights,
        externalId: copyExternalId,
      });
    },
    onMutate: async (variables) => {
      // Cancel any outgoing refetches (so they don't overwrite our optimistic update). A first
      // load is left running: cancelling it would strand the list loading, and it merges the
      // placeholder from the session registry anyway.
      if (queryClient.getQueryData([useListBlueprintsName]) !== undefined) {
        await queryClient.cancelQueries({ queryKey: [useListBlueprintsName] });
      }

      const placeholder: BlueprintReference = {
        externalId: variables.copyExternalId,
        name: variables.name,
        createdBy: user ?? { email: "", role: "editor" },
        lastOpened: Date.now(),
        visibility: variables.visibility,
        accessType: variables.visibility,
        accessRights: variables.accessRights,
      };

      // No list cached yet (duplicated from a sheet opened by link): the first fetch merges the
      // placeholder in, instead of Home showing a one-row list until that fetch lands.
      queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (prev) =>
        prev
          ? [placeholder, ...prev.filter((bp) => bp.externalId !== placeholder.externalId)]
          : prev
      );
      // A list refetch while the copy is still being written must keep the placeholder row.
      rememberCreatedBlueprint(placeholder, { pending: true });

      setPendingOps((prev) => ({
        ...prev,
        duplicating: prev.duplicating.includes(variables.copyExternalId)
          ? prev.duplicating
          : [...prev.duplicating, variables.copyExternalId],
      }));
    },
    onSuccess: (copy, variables) => {
      queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (prev) => {
        if (!prev) return prev;
        const exists = prev.some((bp) => bp.externalId === variables.copyExternalId);
        if (exists) {
          return prev.map((bp) => (bp.externalId === variables.copyExternalId ? copy : bp));
        }
        return [copy, ...prev];
      });

      rememberCreatedBlueprint(copy);

      setPendingOps((prev) => ({
        ...prev,
        duplicating: prev.duplicating.filter((id) => id !== variables.copyExternalId),
      }));

      toastContext?.showToast({
        title: "Blueprint duplicated",
        message: `"${copy.name}" is ready.`,
        variant: "success",
        action: {
          label: "Open",
          onClick: () => navigate("blueprint", { blueprintId: copy.externalId }),
        },
      });

      void queryClient.invalidateQueries({ queryKey: [useListBlueprintsName] });
    },
    onError: (error, variables) => {
      forgetCreatedBlueprint(variables.copyExternalId);
      queryClient.setQueryData<BlueprintReference[]>([useListBlueprintsName], (prev) =>
        prev ? prev.filter((bp) => bp.externalId !== variables.copyExternalId) : prev
      );

      setPendingOps((prev) => ({
        ...prev,
        duplicating: prev.duplicating.filter((id) => id !== variables.copyExternalId),
      }));

      toastContext?.showToast({
        title: "Couldn't duplicate the blueprint",
        message: error.message,
        variant: "error",
      });
    },
  });
};
