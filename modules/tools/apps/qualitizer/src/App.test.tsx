import { render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import * as appAuth from "./shared/auth";
import * as sdkManager from "./shared/SdkManager";

vi.mock(import("./shared/auth"));
vi.mock("./shared/SdkManager", () => ({
  useSdkManager: vi.fn(),
  SdkManagerProvider: ({ children }: { children: React.ReactNode }) => <>{children}</>,
}));
vi.mock("mixpanel-browser", () => ({
  default: { register: vi.fn(), track: vi.fn(), init: vi.fn() },
}));
vi.mock("./deployment-pack-usage/useDailyDeploymentPackUsageMixpanel", () => ({
  useDailyDeploymentPackUsageMixpanel: vi.fn(),
}));
vi.mock("./health-checks", () => ({
  HealthChecks: () => <div>HealthChecks</div>,
}));

const managerState = (projectResolved: boolean) => ({
  getSdk: vi.fn(),
  sdk: { project: "my-test-project" } as any,
  project: "my-test-project",
  isLoading: false,
  projectResolved,
  availableProjects: ["my-test-project"],
  setSelectedProject: vi.fn(),
});

describe("App", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders loading state while the SDK is loading", () => {
    vi.mocked(appAuth.useAppSdk).mockReturnValue({
      sdk: { project: "my-test-project" } as any,
      isLoading: true,
    });
    vi.mocked(sdkManager.useSdkManager).mockReturnValue(managerState(true));

    render(<App />);
    expect(screen.getByText("Loading...")).toBeInTheDocument();
  });

  it("renders loading state until the project is resolved", () => {
    vi.mocked(appAuth.useAppSdk).mockReturnValue({
      sdk: { project: "my-test-project" } as any,
      isLoading: false,
    });
    vi.mocked(sdkManager.useSdkManager).mockReturnValue(managerState(false));

    render(<App />);
    expect(screen.getByText("Loading...")).toBeInTheDocument();
  });
});
