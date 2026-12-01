import { buttonVariants } from '@cognite/aura/components/button';
import { DropdownMenu, DropdownMenuContent, DropdownMenuHeader, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuTrigger } from '@cognite/aura/components/dropdown-menu';
import { IconPalette } from '@tabler/icons-react';

import { useColorRampTheme } from '@/hooks/useColorRampTheme';
import type { ColorRampId } from '@/lib/colorRampTheme';
import { cn } from '@/lib/utils';

export function ColorRampThemePicker({ triggerClassName }: { triggerClassName?: string }) {
  const { colorRampId, options, setColorRampId } = useColorRampTheme();
  const activeOption = options.find((option) => option.id === colorRampId);

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        aria-label={`Color theme: ${activeOption?.label ?? colorRampId}`}
        className={cn(buttonVariants({ variant: 'ghost', size: 'icon' }), triggerClassName)}
      >
        <IconPalette className="size-5" aria-hidden />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="min-w-[220px]">
        <DropdownMenuHeader>Color theme</DropdownMenuHeader>
        <DropdownMenuRadioGroup
          value={colorRampId}
          onValueChange={(value) => {
            if (value) {
              setColorRampId(value as ColorRampId);
            }
          }}
        >
          {options.map((option) => (
            <DropdownMenuRadioItem key={option.id} value={option.id} className="gap-3">
              <span
                aria-hidden
                className={cn(
                  'size-4 shrink-0 rounded-full border-2',
                  option.swatchClassName,
                )}
              />
              <span className="flex min-w-0 flex-col">
                <span className="text-sm font-medium leading-none">{option.label}</span>
                <span className="text-xs text-muted-foreground">{option.description}</span>
              </span>
            </DropdownMenuRadioItem>
          ))}
        </DropdownMenuRadioGroup>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
