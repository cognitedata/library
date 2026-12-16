import { resolveIconElement } from "@/cogs-compat/icon-map";
import type { ReactNode } from "react";

/**
 * The label of a submenu row: an icon where a Menu.Item has its own, then the text. A Cogs
 * submenu only takes a trailing chevron, so the icon is part of the label.
 */
export const SubmenuRowLabel = ({ icon, children }: { icon: string; children: ReactNode }) => (
  <span className="flex min-w-0 items-center gap-2">
    <span aria-hidden className="flex flex-none">
      {resolveIconElement(icon, { size: 16 })}
    </span>
    <span className="truncate">{children}</span>
  </span>
);
