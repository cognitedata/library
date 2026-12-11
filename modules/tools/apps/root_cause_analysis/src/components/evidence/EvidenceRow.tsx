import { Button } from "@cognite/aura/components/button";
import {
	Tooltip,
	TooltipContent,
	TooltipTrigger,
} from "@cognite/aura/components/tooltip";
import { IconArrowBackUp, IconX } from "@tabler/icons-react";
import type { ReactNode } from "react";

import { ghostIconButtonClassName } from "@/components/evidence/OpenInFusionLink";
import {
	type EvidencePreviewTarget,
	previewKey,
} from "@/hooks/useEvidencePreview";
import { cn } from "@/lib/utils";

export interface EvidenceRowProps {
	title: string;
	subtitle: string;
	description?: string;
	icon: ReactNode;
	selected: boolean;
	removed: boolean;
	onSelect: () => void;
	onRemove: () => void;
	onRestore: () => void;
	previewTarget: EvidencePreviewTarget;
}

export function EvidenceRow({
	title,
	subtitle,
	description,
	icon,
	selected,
	removed,
	onSelect,
	onRemove,
	onRestore,
	previewTarget,
}: EvidenceRowProps) {
	return (
		<li
			data-evidence-preview-key={previewKey(previewTarget)}
			className={cn(
				"flex flex-col",
				selected && "bg-primary/5",
				removed && "opacity-60"
			)}
		>
			<div className="px-4 py-3">
				<div className="flex items-start gap-3">
					<span className="mt-0.5 shrink-0 text-muted-foreground">{icon}</span>
					<div className="min-w-0 flex-1">
						<button
							type="button"
							onClick={onSelect}
							className="w-full text-left"
						>
							<p className="truncate text-sm font-medium text-foreground">
								{title}
							</p>
							<p className="truncate text-xs text-muted-foreground">
								{subtitle}
							</p>
							{description && (
								<p className="mt-1 line-clamp-2 text-xs text-muted-foreground">
									{description}
								</p>
							)}
						</button>
					</div>
					{removed ? (
						<Tooltip>
							<TooltipTrigger
								render={
									<Button
										type="button"
										variant="ghost"
										size="icon"
										onClick={onRestore}
										aria-label={`Use in RCA: ${title}`}
										className={ghostIconButtonClassName}
									>
										<IconArrowBackUp className="size-4" aria-hidden />
									</Button>
								}
							/>
							<TooltipContent>Use in RCA</TooltipContent>
						</Tooltip>
					) : (
						<Button
							type="button"
							variant="ghost"
							size="icon"
							onClick={onRemove}
							aria-label={`Remove ${title} from investigation`}
							className={ghostIconButtonClassName}
						>
							<IconX className="size-4" aria-hidden />
						</Button>
					)}
				</div>
			</div>
		</li>
	);
}
