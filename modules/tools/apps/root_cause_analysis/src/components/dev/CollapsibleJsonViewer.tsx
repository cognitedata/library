import { IconChevronDown, IconChevronRight } from '@tabler/icons-react';
import { useCallback, useMemo, useState } from 'react';

const ROOT_PATH = 'root';

function isExpandable(value: unknown): value is Record<string, unknown> | unknown[] {
  return value !== null && typeof value === 'object';
}

function collectCollapsiblePaths(value: unknown, path = ROOT_PATH): string[] {
  if (!isExpandable(value)) {
    return [];
  }

  const paths = [path];

  if (Array.isArray(value)) {
    value.forEach((item, index) => {
      paths.push(...collectCollapsiblePaths(item, `${path}[${index}]`));
    });
    return paths;
  }

  for (const [key, child] of Object.entries(value)) {
    paths.push(...collectCollapsiblePaths(child, `${path}.${key}`));
  }

  return paths;
}

function formatPrimitive(value: unknown): string {
  if (typeof value === 'string') {
    return JSON.stringify(value);
  }
  if (value === null) {
    return 'null';
  }
  if (value === undefined) {
    return 'undefined';
  }
  return String(value);
}

function collectionLabel(value: Record<string, unknown> | unknown[]): string {
  if (Array.isArray(value)) {
    return `Array(${value.length})`;
  }
  return `Object(${Object.keys(value).length})`;
}

interface JsonTreeNodeProps {
  label?: string;
  path: string;
  value: unknown;
  collapsedPaths: ReadonlySet<string>;
  onToggle: (path: string) => void;
  depth: number;
}

function JsonTreeNode({
  label,
  path,
  value,
  collapsedPaths,
  onToggle,
  depth,
}: JsonTreeNodeProps) {
  const paddingLeft = depth * 16;

  if (!isExpandable(value)) {
    return (
      <div className="py-0.5 font-mono text-xs" style={{ paddingLeft }}>
        {label ? (
          <>
            <span className="text-muted-foreground">{label}: </span>
            <span className="text-foreground">{formatPrimitive(value)}</span>
          </>
        ) : (
          <span className="text-foreground">{formatPrimitive(value)}</span>
        )}
      </div>
    );
  }

  const isCollapsed = collapsedPaths.has(path);
  const entries = Array.isArray(value)
    ? value.map((item, index) => ({ key: String(index), value: item }))
    : Object.entries(value).map(([key, item]) => ({ key, value: item }));

  return (
    <div className="font-mono text-xs">
      <button
        type="button"
        aria-expanded={!isCollapsed}
        className="flex w-full items-center gap-1 py-0.5 text-left hover:bg-muted/50"
        style={{ paddingLeft }}
        onClick={() => onToggle(path)}
      >
        {isCollapsed ? (
          <IconChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground" aria-hidden />
        ) : (
          <IconChevronDown className="h-3.5 w-3.5 shrink-0 text-muted-foreground" aria-hidden />
        )}
        {label ? <span className="text-muted-foreground">{label}: </span> : null}
        <span className="text-foreground/80">{collectionLabel(value)}</span>
      </button>
      {!isCollapsed &&
        entries.map(({ key, value: child }) => (
          <JsonTreeNode
            key={`${path}.${key}`}
            label={key}
            path={Array.isArray(value) ? `${path}[${key}]` : `${path}.${key}`}
            value={child}
            collapsedPaths={collapsedPaths}
            onToggle={onToggle}
            depth={depth + 1}
          />
        ))}
    </div>
  );
}

export interface CollapsibleJsonViewerProps {
  value: unknown;
}

export function CollapsibleJsonViewer({ value }: CollapsibleJsonViewerProps) {
  const collapsiblePaths = useMemo(() => collectCollapsiblePaths(value), [value]);
  const [collapsedPaths, setCollapsedPaths] = useState<ReadonlySet<string>>(() => new Set());

  const togglePath = useCallback((path: string) => {
    setCollapsedPaths((current) => {
      const next = new Set(current);
      if (next.has(path)) {
        next.delete(path);
      } else {
        next.add(path);
      }
      return next;
    });
  }, []);

  const expandAll = useCallback(() => {
    setCollapsedPaths(new Set());
  }, []);

  const collapseAll = useCallback(() => {
    setCollapsedPaths(new Set(collapsiblePaths));
  }, [collapsiblePaths]);

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <div className="flex shrink-0 items-center gap-2 border-b border-border px-6 py-2">
        <button
          type="button"
          className="text-xs text-primary hover:underline"
          onClick={expandAll}
        >
          Expand all
        </button>
        <button
          type="button"
          className="text-xs text-primary hover:underline"
          onClick={collapseAll}
        >
          Collapse all
        </button>
      </div>
      <div className="min-h-0 flex-1 overflow-auto px-6 py-4">
        <JsonTreeNode
          path={ROOT_PATH}
          value={value}
          collapsedPaths={collapsedPaths}
          onToggle={togglePath}
          depth={0}
        />
      </div>
    </div>
  );
}
