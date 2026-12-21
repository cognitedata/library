/**
 * Navigation Component
 *
 * Main navigation header for the application.
 * Displays the app branding and navigation links.
 */

import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useAppRole } from "@/Blueprint/hooks/useAppRole";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import CogniteLogoBlack from "@/assets/Cognite_Logomark_Black.svg";
import { FeedbackModal } from "@/components/FeedbackModal/FeedbackModal";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/aura/dropdown-menu";
import { OpenAtlasButton } from "@/components/layout/OpenAtlasButton";
import { type Page, useNavigation } from "@/contexts/NavigationContext";
import { cn } from "@/utils/ui";
import { useMemo, useState } from "react";

function initialsFromEmail(email: string): string {
  const local = email.split("@")[0]?.trim() || "";
  if (!local) return "?";
  const parts = local.split(/[.\-_]/).filter(Boolean);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase().slice(0, 2);
  }
  return local.slice(0, 2).toUpperCase();
}

export function Navigation() {
  const { currentPage, navigate } = useNavigation();
  const { user } = useServiceContext();
  const { role } = useAppRole();
  const blueprintAgentId = useBlueprintAgentId();
  const [feedbackOpen, setFeedbackOpen] = useState(false);

  const email = user?.email || "User";
  const avatarInitials = useMemo(() => initialsFromEmail(email), [email]);

  /* Blueprint has its own top bar (back, title, account); avoid stacking two headers. */
  if (currentPage === "blueprint") {
    return null;
  }

  const navItems = [
    { id: "home", label: "Blueprints" },
    { id: "ruleLibrary", label: "Rule Library" },
    ...(blueprintAgentId ? [{ id: "reports", label: "Reports" }] : []),
  ];

  const roleColors = {
    viewer: "#6b7280",
    editor: "#2563eb",
    superuser: "#dc2626",
  };

  const roleLabels = {
    viewer: "Viewer",
    editor: "Editor",
    superuser: "Superuser",
  };

  return (
    <header className="sticky top-0 z-50 border-b border-border bg-background">
      <div className="flex h-14 items-center justify-between px-5">
        {/* Left section: Logo and Nav links */}
        <div className="flex items-center gap-8">
          {/* Logo */}
          <button
            type="button"
            onClick={() => navigate("home")}
            className="flex items-center justify-center"
          >
            <img src={CogniteLogoBlack} alt="Cognite" className="h-8 w-auto" />
          </button>

          {/* Navigation Links */}
          <nav className="flex items-center gap-2">
            {navItems.map((item) => {
              const isActive = currentPage === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => navigate(item.id as Page)}
                  className={cn(
                    "relative px-4 py-2 text-base font-medium transition-colors",
                    isActive ? "text-foreground" : "text-muted-foreground hover:text-foreground"
                  )}
                >
                  {item.label}
                  {isActive && (
                    <span className="absolute bottom-0 left-4 right-4 h-0.5 bg-foreground" />
                  )}
                </button>
              );
            })}
          </nav>
        </div>

        {/* Right section: Atlas + user profile (Feedback lives in account menu) */}
        <div className="flex items-center gap-3">
          <OpenAtlasButton />
          <FeedbackModal visible={feedbackOpen} onClose={() => setFeedbackOpen(false)} />
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button
                type="button"
                aria-label="Open account menu"
                className="flex items-center gap-3 rounded-lg px-3 py-1.5 transition-colors hover:bg-gray-100"
              >
                <div className="flex flex-col items-end">
                  <span className="text-sm font-medium text-foreground">{email}</span>
                  <span
                    className="text-xs font-semibold capitalize"
                    style={{ color: roleColors[role] }}
                  >
                    {roleLabels[role]}
                  </span>
                </div>
                <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-gray-100 text-xs font-semibold text-gray-700">
                  {avatarInitials}
                </div>
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end" className="min-w-56">
              <div className="px-2 py-1.5">
                <p className="text-sm font-medium text-foreground">{email}</p>
                <p
                  className="text-xs font-semibold capitalize text-muted-foreground"
                  style={{ color: roleColors[role] }}
                >
                  {roleLabels[role]}
                </p>
              </div>
              <DropdownMenuSeparator />
              <DropdownMenuItem onSelect={() => navigate("settings")}>Settings</DropdownMenuItem>
              <DropdownMenuItem onSelect={() => setFeedbackOpen(true)}>Feedback</DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      </div>
    </header>
  );
}
