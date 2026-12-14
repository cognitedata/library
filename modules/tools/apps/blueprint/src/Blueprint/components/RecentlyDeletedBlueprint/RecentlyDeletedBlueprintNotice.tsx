import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useRestoreBlueprintMutation } from "@/Blueprint/hooks/useMutation/useRestoreBlueprintMutation";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintReference } from "@/Blueprint/typings";
import { getBlueprintActionAvailability } from "@/Blueprint/utils/blueprint-actions";
import { useNavigation } from "@/contexts/NavigationContext";
import { Button } from "@cognite/cogs.js";
import { IconTrash } from "@tabler/icons-react";
import dayjs from "dayjs";

/** Shown instead of the canvas when a link opens a blueprint that is in Recently deleted. */
export function RecentlyDeletedBlueprintNotice({ blueprint }: { blueprint: BlueprintReference }) {
  const { blueprintService } = useServiceContext();
  const { canEdit, canAdminister } = useAppRole();
  const { navigate } = useNavigation();
  const restore = useRestoreBlueprintMutation();
  const canRestore = getBlueprintActionAvailability(blueprint, blueprintService, {
    canEdit,
    canAdminister,
    place: "blueprint",
  }).restore;
  const deletedBy = blueprint.deletedBy?.email;

  return (
    <section
      aria-labelledby="recently-deleted-blueprint-title"
      className="flex h-full w-full items-center justify-center p-6"
    >
      <div className="flex max-w-md flex-col items-center gap-3 text-center">
        <IconTrash className="size-8 text-muted-foreground" aria-hidden />
        <h1
          id="recently-deleted-blueprint-title"
          className="m-0 text-lg font-semibold text-foreground"
        >
          This blueprint is in Recently deleted
        </h1>
        <p className="m-0 text-sm text-muted-foreground">
          <span className="font-medium text-foreground">
            {blueprint.name?.trim() || "Untitled Blueprint"}
          </span>{" "}
          was deleted{deletedBy ? ` by ${deletedBy}` : ""}
          {blueprint.deletedAt ? ` on ${dayjs(blueprint.deletedAt).format("MMM D, YYYY")}` : ""}.{" "}
          {canRestore ? "Restore it to open it again." : "Ask the owner to restore it."}
        </p>
        <div className="mt-2 flex gap-2">
          {canRestore && (
            <Button
              type="primary"
              loading={restore.isPending}
              disabled={restore.isPending}
              onClick={() => restore.mutate(blueprint)}
            >
              Restore
            </Button>
          )}
          <Button type="ghost" disabled={restore.isPending} onClick={() => navigate("home")}>
            Back to blueprints
          </Button>
        </div>
      </div>
    </section>
  );
}
