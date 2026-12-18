import { IconGridDots } from "@tabler/icons-react";
import type { ISOEquipmentProfile } from "@/data/iso14224Reference";
import { cn } from "@/lib/utils";
import { IsoPanel, IsoUnrecognisedClassFallback } from "./IsoPanel";

interface FailureModeMatrixPanelProps {
	profile: ISOEquipmentProfile | null;
}

export function FailureModeMatrixPanel({
	profile,
}: FailureModeMatrixPanelProps) {
	return (
		<IsoPanel
			icon={
				<IconGridDots className="h-4 w-4 text-muted-foreground" aria-hidden />
			}
			title="Failure mode–mechanism matrix"
			subtitle={
				profile
					? `Which mechanisms drive each failure mode for ${profile.classLabel}`
					: "No matrix data available."
			}
		>
			{profile ? (
				<FailureModeMatrix profile={profile} />
			) : (
				<IsoUnrecognisedClassFallback subject="failure mode–mechanism matrix" />
			)}
		</IsoPanel>
	);
}

function FailureModeMatrix({ profile }: { profile: ISOEquipmentProfile }) {
	const { failureModes, failureMechanisms } = profile;

	if (failureModes.length === 0 || failureMechanisms.length === 0) {
		return (
			<p className="text-xs italic text-muted-foreground">
				No mechanism mapping available.
			</p>
		);
	}

	return (
		<div className="overflow-hidden rounded-lg border border-border">
			<div className="overflow-x-auto">
				<table className="w-full border-separate border-spacing-0 text-xs">
					<thead>
						<tr className="bg-muted/40">
							<th className="sticky left-0 z-10 min-w-[200px] border-r border-border/50 bg-muted/40 px-4 py-2.5 text-left font-semibold text-muted-foreground">
								Mechanism
							</th>
							{failureModes.map((fm) => (
								<th
									key={fm.code}
									className="min-w-[56px] px-2 py-2.5 text-center font-semibold text-muted-foreground"
									title={fm.name}
								>
									<span className="text-xs">{fm.abbreviation}</span>
								</th>
							))}
							<th className="min-w-[48px] border-l border-border/50 px-3 py-2.5 text-center font-semibold text-muted-foreground">
								<span className="text-xs">Hits</span>
							</th>
						</tr>
					</thead>
					<tbody>
						{failureMechanisms.map((mech, index) => {
							const modeSet = new Set(mech.applicableModes);
							const matchCount = failureModes.filter((fm) =>
								modeSet.has(fm.code)
							).length;

							return (
								<tr
									key={mech.code}
									className={cn(
										"transition-colors hover:bg-muted/20",
										index % 2 === 0 ? "bg-background" : "bg-muted/15"
									)}
								>
									<td className="sticky left-0 z-10 border-r border-border/50 bg-inherit px-4 py-2.5 font-medium text-foreground">
										<span className="mr-2 font-mono text-xs text-muted-foreground">
											{mech.abbreviation}
										</span>
										{mech.name}
									</td>
									{failureModes.map((fm) => (
										<td key={fm.code} className="px-2 py-2.5 text-center">
											{modeSet.has(fm.code) ? (
												<span
													className="inline-block h-4 w-4 rounded bg-blue-500/70"
													title={`${mech.name} → ${fm.name}`}
												/>
											) : (
												<span className="inline-block h-4 w-4 rounded bg-muted/15" />
											)}
										</td>
									))}
									<td className="border-l border-border/50 px-3 py-2.5 text-center">
										<span className="text-xs font-medium tabular-nums text-muted-foreground">
											{matchCount}/{failureModes.length}
										</span>
									</td>
								</tr>
							);
						})}
					</tbody>
				</table>
			</div>
		</div>
	);
}
