import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useRestoreBlueprintMutation } from "@/Blueprint/hooks/useMutation/useRestoreBlueprintMutation";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintReference } from "@/Blueprint/typings";
import { getBlueprintActionAvailability } from "@/Blueprint/utils/blueprint-actions";
import { useNavigation } from "@/contexts/NavigationContext";
import { Button } from "@cognite/cogs.js";
import { IconTrash } from "@tabler/icons-react";

/**
 * Shown over an open editor whose blueprint was deleted underneath it: saving has stopped for
 * good, so the page says so instead of looking busy. Restore brings the blueprint back (when the
 * user may) and `onRestored` lets saving resume.
 */
export function RecentlyDeletedSaveNotice({
  blueprint,
  removedForGood,
  message,
  onRestored,
}: {
  blueprint: BlueprintReference | undefined;
  /** Deleted permanently: there is nothing to restore. */
  removedForGood: boolean;
  message: string;
  onRestored: () => void;
}) {
  const { blueprintService } = useServiceContext();
  const { canEdit, canAdminister } = useAppRole();
  const { navigate } = useNavigation();
  const restore = useRestoreBlueprintMutation();
  const archived = blueprint ? { ...blueprint, isArchived: true } : undefined;
  const canRestore =
    !removedForGood &&
    getBlueprintActionAvailability(archived, blueprintService, {
      canEdit,
      canAdminister,
      place: "blueprint",
    }).restore;

  return (
    <div
      role="alert"
      className="absolute left-1/2 top-16 z-[900] flex w-max max-w-[min(640px,90%)] -translate-x-1/2 items-center gap-3 rounded-md border border-border bg-background px-4 py-3 shadow-lg"
    >
      <IconTrash className="size-5 shrink-0 text-muted-foreground" aria-hidden />
      <p className="m-0 text-sm font-medium text-foreground">{message}</p>
      <div className="flex shrink-0 gap-2">
        {canRestore && archived && (
          <Button
            type="primary"
            size="small"
            loading={restore.isPending}
            disabled={restore.isPending}
            onClick={() => restore.mutate(archived, { onSuccess: onRestored })}
          >
            Restore
          </Button>
        )}
        <Button
          type="ghost"
          size="small"
          disabled={restore.isPending}
          onClick={() => navigate("home")}
        >
          Back to blueprints
        </Button>
      </div>
    </div>
  );
}
