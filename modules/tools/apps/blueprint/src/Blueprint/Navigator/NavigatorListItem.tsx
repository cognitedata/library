import { CollapseHeaderRow } from "@/Blueprint/Collapse/elements";
import { SidebarMenuRow, SidebarMenuText } from "@/Blueprint/Sidebar/elements";
import { Menu } from "@cognite/cogs.js";
import type { CSSProperties, ReactNode } from "react";

/** Shared Menu.Item chrome for Data sidebar rows (documents, assets, timeseries). */
export const navigatorListItemStyle: CSSProperties = {
  justifyContent: "flex-start",
  cursor: "pointer",
};

type NavigatorListItemProps = {
  label: string;
  icon: ReactNode;
  onClick?: () => void;
  disabled?: boolean;
  /** Extra left padding for nested rows (e.g. linked assets under a document). */
  indent?: number;
  trailing?: ReactNode;
};

export const NavigatorListItem = ({
  label,
  icon,
  onClick,
  disabled,
  indent,
  trailing,
}: NavigatorListItemProps) => (
  <Menu.Item
    onClick={onClick}
    disabled={disabled}
    style={{
      ...navigatorListItemStyle,
      ...(indent != null ? { paddingLeft: indent } : {}),
      ...(disabled ? { opacity: 0.6, cursor: undefined } : {}),
    }}
  >
    <CollapseHeaderRow>
      <SidebarMenuRow justifyContent="flex-start">
        {icon}
        <SidebarMenuText title={label}>{label}</SidebarMenuText>
      </SidebarMenuRow>
      {trailing}
    </CollapseHeaderRow>
  </Menu.Item>
);
