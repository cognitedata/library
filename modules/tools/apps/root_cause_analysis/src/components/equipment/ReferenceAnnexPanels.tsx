import { IconEye, IconShieldCheck } from "@tabler/icons-react";
import { DETECTION_METHODS, SEVERITY_CLASSES } from "@/data/iso14224Reference";
import { cn } from "@/lib/utils";

const SEVERITY_COLOR_MAP: Record<string, { badge: string; accent: string }> = {
	CR: {
		badge: "text-red-600 bg-red-500/10 border-red-500/25",
		accent: "border-l-red-500/50",
	},
	DG: {
		badge: "text-amber-600 bg-amber-500/10 border-amber-500/25",
		accent: "border-l-amber-500/50",
	},
	IN: {
		badge: "text-sky-600 bg-sky-500/10 border-sky-500/25",
		accent: "border-l-sky-500/50",
	},
};

export function ReferenceAnnexPanels() {
	return (
		<div className="space-y-3 border-t border-border/60 pt-2">
			<p className="text-xs font-medium text-muted-foreground">
				Standard reference tables (all equipment classes)
			</p>
			<div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
				<section className="rounded-lg border border-border/50 bg-muted/10 p-5">
					<h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
						<IconEye className="h-4 w-4 text-muted-foreground" aria-hidden />
						Detection methods (ISO 14224 Annex A.2)
					</h2>
					<p className="mb-4 text-xs leading-relaxed text-muted-foreground">
						Bundled ISO 14224:2016 reference. The app does not assign or store a
						detection method for this investigation.
					</p>
					<div className="overflow-hidden rounded-lg border border-border/50 bg-background/60">
						<table className="w-full text-xs">
							<thead>
								<tr className="bg-muted/40">
									<th className="w-[60px] px-3 py-2 text-left font-semibold text-muted-foreground">
										Code
									</th>
									<th className="px-3 py-2 text-left font-semibold text-muted-foreground">
										Method
									</th>
								</tr>
							</thead>
							<tbody>
								{DETECTION_METHODS.map((dm, index) => (
									<tr
										key={dm.code}
										className={
											index % 2 === 0 ? "bg-background" : "bg-muted/10"
										}
									>
										<td className="px-3 py-2 align-top">
											<span className="inline-flex min-w-[48px] items-center justify-center whitespace-nowrap rounded-md border border-sky-500/20 bg-sky-500/10 px-2 py-1 font-mono text-xs font-semibold text-sky-600">
												{dm.code}
											</span>
										</td>
										<td className="px-3 py-2">
											<span className="font-medium text-foreground">
												{dm.method}
											</span>
											<p className="mt-0.5 text-xs leading-snug text-muted-foreground">
												{dm.description}
											</p>
										</td>
									</tr>
								))}
							</tbody>
						</table>
					</div>
				</section>

				<section className="rounded-lg border border-border/50 bg-muted/10 p-5">
					<h2 className="mb-1 flex items-center gap-2 text-xl font-semibold text-foreground">
						<IconShieldCheck
							className="h-4 w-4 text-muted-foreground"
							aria-hidden
						/>
						Severity classes (ISO 14224 Annex A.1)
					</h2>
					<p className="mb-4 text-xs leading-relaxed text-muted-foreground">
						Bundled ISO 14224:2016 reference. The app does not assign or store a
						severity classification for this investigation.
					</p>
					<div className="space-y-4">
						{SEVERITY_CLASSES.map((severity) => {
							const colors = SEVERITY_COLOR_MAP[severity.code];

							return (
								<div
									key={severity.code}
									className={cn(
										"rounded-lg border border-border/50 border-l-[3px] p-3",
										colors?.accent ?? "border-l-muted-foreground/30"
									)}
								>
									<span
										className={cn(
											"inline-flex items-center rounded border px-2 py-0.5 text-xs font-semibold",
											colors?.badge ??
												"border-muted-foreground/25 bg-muted/10 text-muted-foreground"
										)}
									>
										{severity.code} — {severity.label}
									</span>
									<p className="mt-2 text-xs leading-relaxed text-muted-foreground">
										{severity.description}
									</p>
									<div className="mt-2 flex flex-wrap gap-1.5">
										{severity.examples.map((example) => (
											<span
												key={example}
												className="rounded-full bg-muted/50 px-2 py-0.5 text-xs text-muted-foreground"
											>
												{example}
											</span>
										))}
									</div>
								</div>
							);
						})}
					</div>
				</section>
			</div>
		</div>
	);
}
