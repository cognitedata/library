/**
 * ISO 14224 cause map — five fixed sections, concurrent loading affordances.
 */

import { Button } from "@cognite/aura/components/button";
import { IconX } from "@tabler/icons-react";
import { useCallback, useState } from "react";

import { cn } from "@/lib/utils";
import type { CauseMapLevel } from "@/stores/causeMapStore";
import {
	AnimatingLevelBody,
	RejectedItemsList,
	SectionEmpty,
	SectionSkeleton,
	SectionThinkingBlock,
	SimpleChosen,
} from "./CauseMapSectionContent";
import { CauseMapSectionMenu } from "./CauseMapSectionMenu";

const SECTION_TITLES = [
	"Equipment Class",
	"Failure Mode",
	"Failure Mechanism",
	"Root Cause Category",
	"Root Cause",
] as const;

function CauseMapFiveSections({
	levels,
	variant,
	analysisComplete,
	isLoading,
	rcaAgentRunning,
}: {
	levels: CauseMapLevel[];
	variant: "live" | "inspect";
	analysisComplete: boolean;
	isLoading: boolean;
	rcaAgentRunning: boolean;
}) {
	const frontierIndex = levels.length;
	const [expandedSections, setExpandedSections] = useState<Set<number>>(
		new Set()
	);

	const toggleSection = useCallback((idx: number) => {
		setExpandedSections((prev) => {
			const next = new Set(prev);
			if (next.has(idx)) next.delete(idx);
			else next.add(idx);
			return next;
		});
	}, []);

	return (
		<div className="space-y-5 [&>*:first-child]:mt-0">
			{SECTION_TITLES.map((title, i) => {
				const level = levels[i];
				const isLatestLive =
					variant === "live" &&
					!analysisComplete &&
					level &&
					i === levels.length - 1;
				const chosen = level
					? level.evaluations.find((e) => e.key === level.selectedKey)
					: undefined;
				const isFrontier =
					!analysisComplete &&
					isLoading &&
					i === frontierIndex &&
					frontierIndex < SECTION_TITLES.length;
				const showThinkingHere =
					isFrontier && (rcaAgentRunning || levels.length === 0);

				const showMenu = level && chosen && !isLatestLive;

				return (
					<div key={title} className="space-y-2 cause-map-level-enter">
						<div className="flex items-center justify-between">
							<h3 className="text-xs font-semibold text-muted-foreground uppercase tracking-wider">
								{title}
							</h3>
							{showMenu && (
								<CauseMapSectionMenu
									showRejected={expandedSections.has(i)}
									onToggleRejected={() => toggleSection(i)}
								/>
							)}
						</div>
						{showThinkingHere && <SectionThinkingBlock />}
						{!level &&
							!showThinkingHere &&
							(analysisComplete ? (
								<SectionEmpty />
							) : (
								<SectionSkeleton index={i} />
							))}
						{level && chosen && isLatestLive && (
							<AnimatingLevelBody level={level} />
						)}
						{level && chosen && !isLatestLive && (
							<SimpleChosen evaluation={chosen} />
						)}
						{level && !chosen && <SectionEmpty />}
						{level && expandedSections.has(i) && (
							<RejectedItemsList level={level} />
						)}
					</div>
				);
			})}
		</div>
	);
}

export function Iso14224Header({
	className,
	onClose,
}: {
	className?: string;
	onClose?: () => void;
}) {
	return (
		<header
			className={cn(
				"shrink-0 text-left py-2.5 px-4 border-b border-border/50 flex items-center justify-between",
				className
			)}
		>
			<h2 className="text-xs font-semibold uppercase tracking-widest text-muted-foreground">
				ISO 14224 Cause Map
			</h2>
			{onClose && (
				<Button
					type="button"
					variant="ghost"
					size="icon"
					aria-label="Close cause map panel"
					onClick={onClose}
				>
					<IconX className="w-3.5 h-3.5" aria-hidden />
				</Button>
			)}
		</header>
	);
}

export function CauseMapThinkingPanel({
	variant,
	levels,
	isLoading,
	rcaAgentRunning,
	className,
}: {
	variant: "live" | "inspect";
	levels: CauseMapLevel[];
	/** False while RCA page is loading — keeps skeletons on empty slots (incl. Python init). */
	isLoading: boolean;
	rcaAgentRunning: boolean;
	className?: string;
}) {
	const analysisComplete = variant === "inspect" || !isLoading;

	return (
		<section
			className={cn(
				"rounded-xl border border-border/60 bg-background/80 px-4 py-5",
				className
			)}
		>
			<CauseMapFiveSections
				levels={levels}
				variant={variant}
				analysisComplete={analysisComplete}
				isLoading={isLoading}
				rcaAgentRunning={rcaAgentRunning}
			/>
		</section>
	);
}
