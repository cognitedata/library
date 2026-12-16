let runtimeProject: string | undefined;

/** Set once the CDF client is known, so links and settings follow the project the app runs in. */
export function setRuntimeProject(project: string | undefined): void {
  runtimeProject = project?.trim() || undefined;
}

export function getRuntimeProject(): string | undefined {
  return runtimeProject;
}
