import { buttonVariants } from '@cognite/aura/components/button';
import { IconExternalLink } from '@tabler/icons-react';

import { cn } from '@/lib/utils';

interface OpenInFusionLinkProps {
  href: string;
  label?: string;
  className?: string;
}

export const ghostIconButtonClassName = 'h-8 w-8 shrink-0 text-muted-foreground';

export function OpenInFusionLink({
  href,
  label = 'Open in Cognite Fusion',
  className,
}: OpenInFusionLinkProps) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      title={label}
      aria-label={label}
      className={buttonVariants({
        variant: 'ghost',
        size: 'icon',
        className: cn(ghostIconButtonClassName, className),
      })}
    >
      <IconExternalLink className="size-4" aria-hidden />
    </a>
  );
}
