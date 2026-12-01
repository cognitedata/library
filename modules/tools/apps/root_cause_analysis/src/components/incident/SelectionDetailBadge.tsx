import { Badge } from '@cognite/aura/components/badge';
import { IconLoader2, IconX } from '@tabler/icons-react';
import { createElement, type ReactNode } from 'react';

import { cn } from '@/lib/utils';
import { getIntakeSelectionConfig, type IntakeSelectionKind } from '@/services/cdfViews';
import {
  getSourceRefBadgeClasses,
  SOURCE_REF_BADGE_STYLES,
  type EntityBadgeVariant,
} from '@/services/sourceRefBadgeStyles';

export interface SelectionDetailBadgeProps {
  kind?: IntakeSelectionKind;
  label: string;
  detail?: string;
  subDetail?: string;
  icon?: ReactNode;
  variant?: EntityBadgeVariant;
  onClear?: () => void;
  fullWidth?: boolean;
}

function renderBadgeIcon(variant: EntityBadgeVariant, className = 'size-3.5'): ReactNode {
  const Icon = SOURCE_REF_BADGE_STYLES[variant].icon;
  return createElement(
    'span',
    { 'aria-hidden': true },
    createElement(Icon, { className }),
  );
}

function SelectionDetailBadgeClearButton({
  clearLabel,
  onClear,
}: {
  clearLabel?: string;
  onClear: () => void;
}) {
  return (
    <button
      type="button"
      aria-label={clearLabel ?? 'Clear selection'}
      onClick={onClear}
      className="-mr-1 -mt-0.5 shrink-0 rounded-md p-1 text-current/60 hover:bg-black/5 hover:text-current dark:hover:bg-white/10"
    >
      <IconX className="size-4" aria-hidden />
    </button>
  );
}

function SelectionDetailBadgeText({
  label,
  detail,
  subDetail,
  detailClassName,
}: {
  label: string;
  detail?: string;
  subDetail?: string;
  detailClassName: string;
}) {
  return (
    <span className="flex min-w-0 flex-1 flex-col gap-0.5 wrap-break-word text-left">
      <span className="font-medium">{label}</span>
      {detail && <span className={detailClassName}>{detail}</span>}
      {subDetail && <span className="text-xs font-mono opacity-60">{subDetail}</span>}
    </span>
  );
}

function SelectionDetailBadgeContent({
  label,
  detail,
  subDetail,
  icon,
  variant,
  onClear,
  clearLabel,
  fullWidth = false,
}: Omit<SelectionDetailBadgeProps, 'kind'> & { clearLabel?: string }) {
  const clearButton =
    onClear !== undefined ? (
      <SelectionDetailBadgeClearButton clearLabel={clearLabel} onClear={onClear} />
    ) : null;

  if (variant) {
    return (
      <div
        className={cn(
          fullWidth ? 'flex w-full' : 'inline-flex max-w-full',
          'h-auto min-h-5 min-w-0 items-start gap-2 overflow-visible rounded-md border px-3 py-1.5 whitespace-normal',
          fullWidth && 'rounded-lg py-2.5',
          getSourceRefBadgeClasses(variant),
          'text-foreground [&_svg]:text-foreground',
        )}
      >
        {icon && <span className="shrink-0">{icon}</span>}
        <SelectionDetailBadgeText
          label={label}
          detail={detail}
          subDetail={subDetail}
          detailClassName="text-xs opacity-80"
        />
        {clearButton}
      </div>
    );
  }

  return (
    <Badge
      variant="secondary"
      background
      className={cn(
        'h-auto min-h-5 min-w-0 items-start gap-2 overflow-visible whitespace-normal',
        fullWidth ? 'flex w-full' : 'max-w-full',
      )}
    >
      {icon && <span className="shrink-0">{icon}</span>}
      <SelectionDetailBadgeText
        label={label}
        detail={detail}
        subDetail={subDetail}
        detailClassName="text-xs text-muted-foreground"
      />
      {clearButton}
    </Badge>
  );
}

export function SelectionDetailBadge({
  kind,
  label,
  detail,
  subDetail,
  icon,
  variant,
  onClear,
  fullWidth = false,
}: SelectionDetailBadgeProps) {
  const resolvedVariant = variant ?? (kind ? getIntakeSelectionConfig(kind).badgeVariant : undefined);
  const resolvedIcon =
    icon ?? (resolvedVariant ? renderBadgeIcon(resolvedVariant) : undefined);
  const clearLabel = kind ? getIntakeSelectionConfig(kind).clearLabel : undefined;

  return (
    <SelectionDetailBadgeContent
      label={label}
      detail={detail}
      subDetail={subDetail}
      icon={resolvedIcon}
      variant={resolvedVariant}
      onClear={onClear}
      clearLabel={clearLabel}
      fullWidth={fullWidth}
    />
  );
}

export function AssetResolvingBadge() {
  return (
    <SelectionDetailBadge
      label="Resolving linked asset…"
      icon={<IconLoader2 className="size-3.5 animate-spin" aria-hidden />}
    />
  );
}
