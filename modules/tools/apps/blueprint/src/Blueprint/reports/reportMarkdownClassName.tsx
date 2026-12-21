import { cn } from "@/utils/ui";
import type { ReactNode } from "react";

/** Wrapper class for scoped report typography in style.css */
export const REPORT_MARKDOWN_READER_CLASS = "report-markdown-reader";

/** Layout constraints for blueprint report reading view. */
export const reportMarkdownClassName = cn(
  REPORT_MARKDOWN_READER_CLASS,
  "h-auto w-full min-w-0 max-w-full break-words"
);

/** Heading/list overrides — spacing is primarily from .report-markdown-reader in style.css. */
export const reportMessageComponents = {
  h1: ({ children }: { children?: ReactNode }) => <h1>{children}</h1>,
  h2: ({ children }: { children?: ReactNode }) => <h2>{children}</h2>,
  h3: ({ children }: { children?: ReactNode }) => <h3>{children}</h3>,
  h4: ({ children }: { children?: ReactNode }) => <h4>{children}</h4>,
  p: ({ children }: { children?: ReactNode }) => <p>{children}</p>,
  hr: () => null,
  ul: ({ children }: { children?: ReactNode }) => <ul>{children}</ul>,
  ol: ({ children }: { children?: ReactNode }) => <ol>{children}</ol>,
  li: ({ children }: { children?: ReactNode }) => <li>{children}</li>,
  strong: ({ children }: { children?: ReactNode }) => <strong>{children}</strong>,
};
