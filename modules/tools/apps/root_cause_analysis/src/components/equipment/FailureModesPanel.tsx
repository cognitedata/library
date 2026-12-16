import { IconAlertTriangle } from "@tabler/icons-react";
import { useState } from "react";
import type {
	ISOEquipmentProfile,
	ISOFailureMode,
} from "@/data/iso14224Reference";
import { cn } from "@/lib/utils";
import { IsoPanel, IsoUnrecognisedClassFallback } from "./IsoPanel";

interface FailureModesPanelProps {
	profile: ISOEquipmentProfile | null;
}

export function FailureModesPanel({ profile }: FailureModesPanelProps) {
	return (
		<IsoPanel
			icon={
				<IconAlertTriangle
					className="h-4 w-4 text-muted-foreground"
					aria-hidden
				/>
			}
			title="Common failure modes"
			subtitle={
				profile
					? `Dominant failure modes for ${profile.classLabel} per ${profile.isoTableRef}`
					: "No equipment-class-specific failure mode data available."
			}
		>
			{profile ? (
				<FailureModeTable modes={profile.failureModes} />
			) : (
				<IsoUnrecognisedClassFallback subject="failure modes" />
			)}
		</IsoPanel>
	);
}

function FailureModeTable({ modes }: { modes: ISOFailureMode[] }) {
	const [expandedCode, setExpandedCode] = useState<string | null>(null);

	return (
		<div className="overflow-hidden rounded-lg border border-border">
			<table className="w-full border-separate border-spacing-0 text-xs">
				<thead>
					<tr className="bg-muted/40">
						<th className="px-4 py-2.5 text-left font-semibold text-muted-foreground">
							Code
						</th>
						<th className="px-4 py-2.5 text-left font-semibold text-muted-foreground">
							Mode
						</th>
						<th className="hidden px-4 py-2.5 text-left font-semibold text-muted-foreground sm:table-cell">
							Frequency
						</th>
					</tr>
				</thead>
				<tbody>
					{modes.map((fm, index) => {
						const isExpanded = expandedCode === fm.code;
						const midpoint = (fm.frequencyRange[0] + fm.frequencyRange[1]) / 2;

						return (
							<tr
								key={fm.code}
								className={cn(
									"cursor-pointer transition-colors hover:bg-muted/30",
									index % 2 === 0 ? "bg-background" : "bg-muted/15"
								)}
								onClick={() => setExpandedCode(isExpanded ? null : fm.code)}
							>
								<td className="px-4 py-2.5 align-top">
									<span className="inline-flex items-center rounded border border-blue-200 bg-blue-50 px-2 py-0.5 font-mono text-xs font-semibold text-blue-700 dark:border-blue-800 dark:bg-blue-900/20 dark:text-blue-300">
										{fm.abbreviation}
									</span>
								</td>
								<td className="px-4 py-2.5 align-top">
									<span className="font-medium text-foreground">{fm.name}</span>
									{isExpanded && (
										<p className="mt-1.5 text-xs leading-relaxed text-muted-foreground">
											{fm.description}
										</p>
									)}
								</td>
								<td className="hidden px-4 py-2.5 align-top sm:table-cell">
									<div className="flex items-center gap-2">
										<div className="h-2 flex-1 overflow-hidden rounded-full bg-muted/50">
											<div
												className="h-full rounded-full bg-blue-500/60"
												style={{ width: `${Math.min(midpoint * 2.5, 100)}%` }}
											/>
										</div>
										<span className="w-[52px] shrink-0 text-right text-xs tabular-nums text-muted-foreground">
											{fm.frequencyRange[0]}–{fm.frequencyRange[1]}%
										</span>
									</div>
								</td>
							</tr>
						);
					})}
				</tbody>
			</table>
		</div>
	);
}
