import { DEV_ROLE_OVERRIDE_KEY } from "@/Blueprint/hooks/getEditAccess";
import type { User } from "@/Blueprint/typings";
import { CDF_USER_VIEW, SHARED_SPACE } from "@/utils/cdf/shared-views";
import { createLogger } from "@/utils/logger";
import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import type { FC } from "react";
import { useEffect, useMemo, useState } from "react";
import { resolveAccessControl } from "../service/access-control";
import { type AccessControlSettings, AppSettingsService } from "../service/app-settings.service";
import BlueprintDMSService from "../service/blueprint-dms.service";
import BlueprintService from "../service/blueprint.service";
import { ServiceContext, type ServiceContextType } from "./service-context";

const log = createLogger("service-provider");

export type { ServiceContextType } from "./service-context";
export { ServiceContext, useServiceContext } from "./service-context";

export interface ServiceProviderProps {
  mockClient?: CogniteClient;
  children: React.ReactNode;
}

function readDevRoleOverride(): "viewer" | "editor" | "superuser" | null {
  if (!import.meta.env.DEV) return null;
  try {
    const override =
      typeof window !== "undefined" ? window.localStorage?.getItem(DEV_ROLE_OVERRIDE_KEY) : null;
    if (override === "viewer" || override === "editor" || override === "superuser") {
      return override;
    }
  } catch {
    // Silently ignore storage issues
  }
  return null;
}

const DevRolePreviewBadge: FC<{ role: string }> = ({ role }) => (
  <div
    data-testid="dev-role-preview-badge"
    className="fixed bottom-3 left-3 z-[99999] flex items-center gap-1.5 rounded-md bg-gray-800 px-2.5 py-1 text-xs font-semibold text-gray-50 shadow-md select-none pointer-events-auto"
  >
    <span>Previewing as {role}</span>
    <button
      type="button"
      onClick={() => {
        try {
          window.localStorage.removeItem(DEV_ROLE_OVERRIDE_KEY);
          window.location.reload();
        } catch {
          // ignore
        }
      }}
      className="ml-1 p-0 text-sm leading-none text-gray-400 hover:text-gray-200 cursor-pointer bg-transparent border-none"
      title="Reset to real role"
    >
      ×
    </button>
  </div>
);

export const ServiceProvider: FC<ServiceProviderProps> = ({ mockClient, children }) => {
  const sdk = useCogniteSdk();
  const client = mockClient || sdk;
  const [user, setUser] = useState<User | undefined>();
  /** Blocks context consumers until the Fusion token is available (avoids startup 401s). */
  const [authReady, setAuthReady] = useState(Boolean(mockClient));
  const [devRoleOverride, setDevRoleOverride] = useState<string | null>(readDevRoleOverride);

  useEffect(() => {
    if (!client) {
      setAuthReady(false);
      setUser(undefined);
      return;
    }

    let cancelled = false;
    if (!mockClient) {
      setAuthReady(false);
      setUser(undefined);
    }

    // Authenticate and decode JWT token to get user info
    client
      .authenticate()
      .then(async (token: string | undefined) => {
        if (cancelled) return;
        if (!token) {
          log.warn("ServiceProvider - No token returned from authenticate()");
          if (!mockClient) setAuthReady(false);
          return;
        }

        if (!mockClient) setAuthReady(true);

        // Decode JWT token to extract user info
        try {
          // JWT format: header.payload.signature
          const parts = token.split(".");
          if (parts.length === 3) {
            // Decode the payload (second part)
            const payload = JSON.parse(atob(parts[1]));

            // Extract user info from token payload
            const email = payload?.email || payload?.ext?.email;
            const uid = payload?.ext?.fuid || payload?.sub;

            // Extract group IDs from JWT token
            const groupIds: string[] = payload?.ext?.ext_group_ids || [];

            if (email) {
              // Load access control settings: try DMS AppConfig first, fall back to bundled app.json
              const appSettings = await AppSettingsService.load(client.project);
              let accessControl = appSettings.accessControl;
              try {
                const dmsConfig = await BlueprintDMSService.loadAppConfig(client);
                accessControl = resolveAccessControl(appSettings.accessControl, dmsConfig);
              } catch {
                // DMS unavailable or view not deployed yet — use app.json config
              }

              // Fetch group memberships to resolve names and source IDs (IdP group names)
              let userGroupNames: string[] = [];
              try {
                const groups = await client.groups.list({ all: false });
                // Collect name, sourceId, and string(id) — any can be used in app.json
                userGroupNames = groups.flatMap(
                  (g) => [g.name, g.sourceId, String(g.id)].filter(Boolean) as string[]
                );
              } catch {
                // Silently fall back to JWT UUID matching
              }

              let role = computeAppRole(userGroupNames, groupIds, accessControl);
              const override = readDevRoleOverride();
              if (override) {
                log.info(`[ServiceProvider] Applying dev role override: ${override}`);
                role = override;
                setDevRoleOverride(override);
              }

              // Ensure CDF_User node exists in cdf_apps_shared
              const rawCdfId = await ensureUserNode(client, email, uid);
              const cdfUserExternalId = rawCdfId.includes("@") ? rawCdfId.toLowerCase() : rawCdfId;

              const userInfo: User = {
                uid: String(uid || email),
                email: email.includes("@") ? email.toLowerCase() : email,
                cdfUserExternalId,
                role,
              };
              setUser(userInfo);

              // Persist BlueprintUser to sp_blueprint_datamodel on login
              BlueprintDMSService.ensureBlueprintUser(client, userInfo).catch((err) =>
                log.warn("[ServiceProvider] Failed to store BlueprintUser:", err)
              );
            } else {
              log.warn("ServiceProvider - No email found in JWT token");
            }
          }
        } catch (decodeError) {
          log.error("ServiceProvider - Error decoding JWT:", decodeError);
        }
      })
      .catch((error) => {
        if (cancelled) return;
        log.error("ServiceProvider - Authentication error:", error);
        if (!mockClient) setAuthReady(false);
      });

    return () => {
      cancelled = true;
    };
  }, [client, mockClient]);

  const blueprintService = useMemo(() => {
    if (client && user) {
      return new BlueprintService(client, {
        uid: String(user.uid || user.email || "unknown"),
        email: user.email,
        cdfUserExternalId: user.cdfUserExternalId,
        role: user.role,
      });
    }

    return undefined;
  }, [client, user]);

  const value = useMemo((): ServiceContextType | null => {
    const resolvedClient = mockClient ?? client;
    if (!resolvedClient) return null;
    return {
      client: resolvedClient,
      blueprintService,
      dmsService: BlueprintDMSService,
      user,
    };
  }, [client, mockClient, blueprintService, user]);

  // Avoid mounting context consumers until Apps API auth has a token (or SDK is reconnecting).
  if (!value || !authReady) return null;

  return (
    <ServiceContext.Provider value={value}>
      {children}
      {import.meta.env.DEV && devRoleOverride ? (
        <DevRolePreviewBadge role={devRoleOverride} />
      ) : null}
    </ServiceContext.Provider>
  );
};

/**
 * Computes app-level role based on CDF group membership.
 * Matches configured IDs against group names (primary) or JWT UUIDs (fallback).
 * This lets app.json use human-readable group names like "Blueprint Superusers".
 * Superuser > Editor > Viewer (default).
 */
/** Normalize a group identifier for loose matching: lowercase, strip spaces and hyphens. */
function slugify(s: string): string {
  return s.toLowerCase().replace(/[\s_-]+/g, "");
}

function computeAppRole(
  groupNames: string[],
  groupUuids: string[],
  cfg: AccessControlSettings
): "viewer" | "editor" | "superuser" {
  const sluggedNames = groupNames.map(slugify);
  const matches = (configured: string) => {
    // Exact match first (numeric IDs, UUIDs, exact source IDs)
    if (groupNames.includes(configured) || groupUuids.includes(configured)) return true;
    // Slug match: case-insensitive, ignoring spaces/hyphens/underscores
    // Allows "blueprint-superusers" to match "Blueprint Superusers"
    return sluggedNames.includes(slugify(configured));
  };

  if (cfg.superuserGroupIds.some(matches)) return "superuser";
  if (cfg.editorGroupIds.some(matches)) return "editor";
  return "viewer";
}

/**
 * Fetch CDF_User node from cdf_apps_shared for the current user
 * Returns the externalId of the user node (email)
 *
 * Note: cdf_apps_shared is a system space. We cannot create user nodes here.
 * User nodes must be pre-created by a central user management service.
 */
async function ensureUserNode(
  client: CogniteClient,
  email: string,
  _uid?: string
): Promise<string> {
  const userExternalId = email; // Use email as externalId

  try {
    // Try to fetch existing user
    const response = await client.instances.retrieve({
      sources: [
        {
          source: {
            type: "view",
            space: CDF_USER_VIEW.space,
            externalId: CDF_USER_VIEW.externalId,
            version: CDF_USER_VIEW.version,
          },
        },
      ],
      items: [
        {
          externalId: userExternalId,
          space: SHARED_SPACE,
          instanceType: "node",
        },
      ],
    });

    if (response.items && response.items.length > 0) {
      log.debug("[ServiceProvider] CDF_User node found:", userExternalId);
      return userExternalId;
    }
  } catch (error) {
    log.warn("[ServiceProvider] CDF_User node not found:", userExternalId, error);
  }

  // Cannot create user nodes in system space cdf_apps_shared
  // User nodes should be pre-created by a central user management service
  // Return email as externalId for direct relations
  log.debug(
    "[ServiceProvider] User node not pre-created. Using email as externalId. User nodes must be created by central user management service."
  );
  return userExternalId;
}
