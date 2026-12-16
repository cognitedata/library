import { useServiceContext } from "../providers/ServiceProvider";

export type AppRoleResult = {
  role: "viewer" | "editor" | "superuser";
  canEdit: boolean;
  canAdminister: boolean;
};

/**
 * Hook to access the current user's app-level role and permissions.
 *
 * Roles:
 * - viewer: Read-only access (default)
 * - editor: Can create, edit, and delete their own blueprints
 * - superuser: All editor rights plus admin actions (e.g., manage global rule library)
 */
export function useAppRole(): AppRoleResult {
  const { user } = useServiceContext();
  const role = user?.role ?? "viewer";

  return {
    role,
    canEdit: role === "editor" || role === "superuser",
    canAdminister: role === "superuser",
  };
}
