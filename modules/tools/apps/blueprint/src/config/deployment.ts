import appJson from "../../app.json";

export type AppDeployment = {
  org?: string;
  project?: string;
  baseUrl?: string;
  cluster?: string;
};

let runtimeProject: string | undefined;

/** Set once the CDF client is known, so links and settings follow the project the app runs in. */
export function setRuntimeProject(project: string | undefined): void {
  runtimeProject = project?.trim() || undefined;
}

export function getRuntimeProject(): string | undefined {
  return runtimeProject;
}

/**
 * The deployment for `project`, or the first one while the project is not known yet. A known
 * project that app.json does not list has none: borrowing another project's entry would point
 * links at that project.
 */
export function findDeployment(
  deployments: AppDeployment[] | undefined,
  project: string | undefined
): AppDeployment | undefined {
  if (!deployments?.length) return undefined;
  if (!project) return deployments[0];
  return deployments.find((entry) => entry.project === project);
}

export function currentDeployment(): AppDeployment | undefined {
  return findDeployment(appJson.deployments as AppDeployment[] | undefined, runtimeProject);
}
