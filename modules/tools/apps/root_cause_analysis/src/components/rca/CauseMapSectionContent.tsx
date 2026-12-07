import { IconCheck, IconX } from "@tabler/icons-react";

import { AgentResolvingLoaderCompact } from "@/components/rca/AgentResolvingLoader";
import { useCauseMapLevelAnimation } from "@/hooks/useCauseMapAnimations";
import { cn } from "@/lib/utils";
import type { CauseMapLevel } from "@/stores/causeMapStore";

export function RejectedItemsList({ level }: { level: CauseMapLevel }) {
	const rejected = level.evaluations.filter((e) => !e.relevant);
	if (rejected.length === 0) return null;
	return (
		<div className="space-y-1.5 mt-2">
			{rejected.map((e) => (
				<div
					key={e.key}
					className="rounded-md border border-red-500/15 bg-red-500/[0.03] px-2.5 py-1.5 flex items-start gap-2"
				>
					<IconX className="w-3.5 h-3.5 text-muted-foreground/45 shrink-0 mt-0.5" />
					<div className="min-w-0 flex-1">
						<span className="text-xs text-muted-foreground line-through">
							{e.label}
						</span>
						{e.reason && (
							<p className="text-xs text-muted-foreground/60 leading-snug mt-0.5">
								{e.reason.length > 160
									? `${e.reason.slice(0, 157).trim()}…`
									: e.reason}
							</p>
						)}
					</div>
				</div>
			))}
		</div>
	);
}

export function SimpleChosen({
	evaluation,
}: {
	evaluation: CauseMapLevel["evaluations"][0];
}) {
	const reason = (evaluation.reason ?? "").trim();
	const sub = reason.length > 220 ? `${reason.slice(0, 217).trim()}…` : reason;

	return (
		<div className="flex items-start gap-2.5 rounded-lg border border-emerald-500/30 bg-background px-3.5 py-3">
			<IconCheck
				className="w-4 h-4 text-emerald-500 shrink-0 mt-0.5"
				strokeWidth={2.5}
			/>
			<div className="min-w-0 flex-1">
				<span className="text-sm font-medium text-foreground leading-snug">
					{evaluation.label}
				</span>
				{sub && (
					<p className="text-xs text-muted-foreground leading-snug mt-0.5">
						{sub}
					</p>
				)}
			</div>
		</div>
	);
}

export function SectionSkeleton({ index }: { index: number }) {
	return (
		<div
			className={cn("h-3 rounded-full bg-muted/15", "cause-map-slot-loading")}
			style={{ animationDelay: `${index * 0.22}s` }}
		/>
	);
}

export function SectionEmpty() {
	return <p className="text-sm text-muted-foreground/60 py-2 pl-0.5">—</p>;
}

function XedOutRow({ label }: { label: string; itemKey: string }) {
	return (
		<div className="rounded-md border border-red-500/15 bg-red-500/[0.03] px-2.5 py-1.5 flex items-center gap-2">
			<IconX className="w-3.5 h-3.5 text-muted-foreground/45 shrink-0" />
			<span className="text-xs text-muted-foreground truncate line-through flex-1 min-w-0">
				{label}
			</span>
		</div>
	);
}

function EvaluatingRow({ label }: { label: string; itemKey: string }) {
	return (
		<div className="rounded-md border border-border/45 px-2.5 py-1.5 flex items-center gap-2 cause-map-evaluating">
			<span className="text-xs text-muted-foreground truncate">{label}</span>
		</div>
	);
}

export function AnimatingLevelBody({ level }: { level: CauseMapLevel }) {
	const { animatedItems, done, isFlashing } = useCauseMapLevelAnimation(level);
	const selected = level.evaluations.find((e) => e.key === level.selectedKey);

	if (done && selected) {
		return <SimpleChosen evaluation={selected} />;
	}

	return (
		<div className="space-y-1.5">
			{animatedItems.map((item) => {
				if (item.status === "idle") {
					return (
						<div
							key={item.key}
							className="rounded-md border border-border/25 px-2.5 py-1.5 opacity-40"
						>
							<span className="text-xs text-muted-foreground">
								{item.label}
							</span>
						</div>
					);
				}
				if (item.status === "evaluating") {
					return (
						<EvaluatingRow
							key={item.key}
							label={item.label}
							itemKey={item.key}
						/>
					);
				}
				if (item.status === "approved") {
					const full = level.evaluations.find((e) => e.key === item.key);
					return (
						<SimpleChosen
							key={item.key}
							evaluation={
								full ?? {
									key: item.key,
									label: item.label,
									relevant: true,
									reason: item.reason,
								}
							}
						/>
					);
				}
				if (item.status === "rejected" && isFlashing(item.key)) {
					return (
						<XedOutRow key={item.key} label={item.label} itemKey={item.key} />
					);
				}
				return null;
			})}
		</div>
	);
}

export function SectionThinkingBlock() {
	return (
		<div className="rounded-lg border border-blue-500/15 bg-blue-500/[0.04] px-2 overflow-hidden flex justify-center">
			<AgentResolvingLoaderCompact />
		</div>
	);
}
