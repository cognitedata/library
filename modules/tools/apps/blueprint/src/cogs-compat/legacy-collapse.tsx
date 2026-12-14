import type { CSSProperties, ReactElement, ReactNode } from "react";
import { Children, isValidElement } from "react";
import { resolveIconElement } from "./icon-map";

export type CollapsePanelProps = {
  isActive?: boolean;
};

type PanelProps = {
  header?: ReactNode;
  children?: ReactNode;
  isActive?: boolean;
  className?: string;
  headerClass?: string;
};

function CollapsePanel(_props: PanelProps) {
  return null;
}
CollapsePanel.displayName = "CogsLegacyCollapsePanel";

type CollapseProps = {
  children?: ReactNode;
  accordion?: boolean;
  activeKey?: string;
  onChange?: (key: string) => void;
  expandIcon?: (props: CollapsePanelProps) => ReactNode;
  className?: string;
};

function CollapseBase({ children, activeKey, onChange, expandIcon, className }: CollapseProps) {
  const panels = Children.toArray(children).filter(
    (child): child is ReactElement<PanelProps> =>
      isValidElement(child) &&
      (child.type === CollapsePanel ||
        (typeof child.type === "function" &&
          (child.type as { displayName?: string }).displayName === "CogsLegacyCollapsePanel"))
  );

  return (
    <div className={className}>
      {panels.map((panel, index) => {
        const key = String(panel.key ?? index);
        const isOpen = activeKey === key;
        const headerClass = panel.props.headerClass;
        const panelClass = panel.props.className;
        return (
          <div key={key} className={panelClass}>
            <button
              type="button"
              className={headerClass}
              style={{
                display: "flex",
                alignItems: "center",
                width: "100%",
                border: "none",
                background: "transparent",
                cursor: "pointer",
                padding: 0,
              }}
              onClick={() => onChange?.(key)}
            >
              {expandIcon?.({ isActive: isOpen })}
              {panel.props.header}
            </button>
            {isOpen ? <div>{panel.props.children}</div> : null}
          </div>
        );
      })}
    </div>
  );
}

export const Collapse = Object.assign(CollapseBase, { Panel: CollapsePanel });

type GraphicProps = {
  type: string;
  style?: CSSProperties;
  className?: string;
};

export function Graphic({ type, style, className }: GraphicProps) {
  return (
    <div className={className} style={{ display: "flex", justifyContent: "center", ...style }}>
      {resolveIconElement(type, { size: 48 })}
    </div>
  );
}
