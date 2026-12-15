import { BLUEPRINT_CONFIG_LOCATION } from "./config-location";

export interface SetupScreenProps {
  message: string;
  issues: readonly string[];
}

export function SetupScreen({ message, issues }: SetupScreenProps) {
  return (
    <div className="flex min-h-screen items-center justify-center bg-background p-6 text-foreground">
      <div className="w-full max-w-2xl rounded-lg border border-border bg-card p-6 shadow-sm">
        <h1 className="text-xl font-semibold">Blueprint configuration required</h1>
        <p className="mt-2 text-sm text-muted-foreground">{message}</p>
        {issues.length > 0 && (
          <ul className="mt-4 list-disc space-y-1 pl-5 font-mono text-xs text-destructive">
            {issues.map((issue) => (
              <li key={issue}>{issue}</li>
            ))}
          </ul>
        )}
        <p className="mt-4 text-sm text-muted-foreground">
          Deploy the{" "}
          <code className="rounded bg-muted px-1 py-0.5 text-xs">
            {BLUEPRINT_CONFIG_LOCATION.nodeExternalId}
          </code>{" "}
          node in space{" "}
          <code className="rounded bg-muted px-1 py-0.5 text-xs">
            {BLUEPRINT_CONFIG_LOCATION.instanceSpace}
          </code>{" "}
          using Cognite Toolkit. See the README &ldquo;Deployment&rdquo; section for setup and
          migration steps.
        </p>
      </div>
    </div>
  );
}
