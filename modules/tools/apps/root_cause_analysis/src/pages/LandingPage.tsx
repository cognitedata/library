import { Button } from "@cognite/aura/components/button";
import { Card, CardContent, CardHeader } from "@cognite/aura/components/card";

import { branding } from "@/config/branding";
import { useNavigation } from "@/hooks/useNavigation";

export function LandingPage() {
	const { navigate } = useNavigation();

	return (
		<div className="flex flex-1 flex-col items-center justify-center px-6 py-12">
			<div className="mb-10 flex max-w-lg flex-col items-center text-center">
				<h1 className="text-3xl font-bold tracking-tight text-foreground sm:text-4xl">
					{branding.landing.headline}
				</h1>
				<p className="mt-3 text-muted-foreground">
					{branding.landing.subheadline}
				</p>
			</div>

			<Card className="w-full max-w-md">
				<CardHeader>
					<h2 className="font-semibold leading-none tracking-tight">
						{branding.landing.ctaLabel}
					</h2>
					<p className="text-sm text-secondary-foreground">
						Select an asset, describe the problem, and walk through evidence
						gathering and RCA analysis.
					</p>
				</CardHeader>
				<CardContent>
					<Button className="w-full" onClick={() => navigate("incident")}>
						{branding.landing.ctaLabel}
					</Button>
				</CardContent>
			</Card>
		</div>
	);
}
