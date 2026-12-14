import { Overline } from "@cognite/cogs.js";
import type { ReactNode } from "react";

type InspectorHeadingProps = {
  children: ReactNode;
  /** Makes the heading the label of a form control (the "Attached to" select). */
  htmlFor?: string;
};

/**
 * The heading of an Inspector section (Link, Attached to, Rules): one look for all of them. The
 * Rules list draws the same `Overline` level.
 */
export function InspectorHeading({ children, htmlFor }: InspectorHeadingProps) {
  return (
    <Overline level={2}>
      {htmlFor ? <label htmlFor={htmlFor}>{children}</label> : children}
    </Overline>
  );
}
