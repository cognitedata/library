import { AppSettingsService } from "@/Blueprint/service/app-settings.service";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import * as appSdk from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import { render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ServiceProvider, useServiceContext } from "./ServiceProvider";

// Consumed via direct hook import; stubbed to control the Cognite SDK instance in ServiceProvider.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: vi.fn(),
}));

// Service class instantiated inside provider; stubbed to prevent DMS network calls during boot.
vi.mock("@/Blueprint/service/blueprint-dms.service", () => ({
  default: class MockBlueprintDMSService {
    static loadAppConfig = vi.fn().mockResolvedValue(null);
    static ensureBlueprintUser = vi.fn().mockResolvedValue("");
    constructor(_client: unknown, _user: unknown) {
      void _client;
      void _user;
    }
  },
}));

/** Avoids BlueprintService ctor firing real DMS validation against incomplete `createMockCogniteClient()`. */
vi.mock("@/Blueprint/service/blueprint-datamodel.service", () => ({
  default: class BlueprintDataModelService {
    constructor(_client: unknown) {
      void _client;
    }
    validateDataModel = vi.fn().mockResolvedValue({ valid: true, errors: [] as string[] });
    isDataModelValidated(): boolean {
      return true;
    }
  },
}));

function jwtFromPayload(payload: Record<string, unknown>): string {
  const body = btoa(JSON.stringify(payload)).replace(/=+$/, "");
  return `h.${body}.s`;
}

describe("ServiceProvider", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.spyOn(console, "debug").mockImplementation(() => {});
    vi.spyOn(AppSettingsService, "load").mockResolvedValue({
      dataModelSettings: {},
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    });
    vi.mocked(BlueprintDMSService.loadAppConfig).mockResolvedValue(null);
    vi.mocked(BlueprintDMSService.ensureBlueprintUser).mockResolvedValue("");
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(createMockCogniteClient());
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("useServiceContext throws outside ServiceProvider", () => {
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    function Bad() {
      useServiceContext();
      return null;
    }
    try {
      expect(() => render(<Bad />)).toThrow(
        "useServiceContext must be used within an ServiceProvider"
      );
    } finally {
      errorSpy.mockRestore();
    }
  });

  it("renders nothing while sdk is unavailable (avoids orphan context consumers)", () => {
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(undefined as unknown as CogniteClient);

    function Consumer() {
      useServiceContext();
      return <span data-testid="should-not-mount">loaded</span>;
    }

    const { container } = render(
      <ServiceProvider>
        <Consumer />
      </ServiceProvider>
    );

    expect(container).toBeEmptyDOMElement();
    expect(screen.queryByTestId("should-not-mount")).not.toBeInTheDocument();
  });

  it("provides mockClient as context client", () => {
    const mock = createMockCogniteClient({ project: "p1" } as Partial<CogniteClient>);
    function Consumer() {
      const { client } = useServiceContext();
      return <span>{client.project}</span>;
    }
    render(
      <ServiceProvider mockClient={mock}>
        <Consumer />
      </ServiceProvider>
    );
    expect(screen.getByText("p1")).toBeInTheDocument();
  });

  it("renders nothing until authenticate returns a token", async () => {
    const mock = createMockCogniteClient({ project: "proj" } as Partial<CogniteClient>);
    let resolveAuth!: (token: string) => void;
    vi.mocked(mock.authenticate).mockReturnValue(
      new Promise((resolve) => {
        resolveAuth = resolve;
      })
    );

    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function Consumer() {
      useServiceContext();
      return <span data-testid="mounted">loaded</span>;
    }

    const { container } = render(
      <ServiceProvider>
        <Consumer />
      </ServiceProvider>
    );

    expect(container).toBeEmptyDOMElement();

    resolveAuth(
      jwtFromPayload({
        email: "late@test.com",
        ext: { email: "late@test.com", fuid: "fuid-1", ext_group_ids: [] as string[] },
      })
    );

    await waitFor(() => {
      expect(screen.getByTestId("mounted")).toBeInTheDocument();
    });
  });

  it("user starts undefined then resolves after authenticate", async () => {
    const mock = createMockCogniteClient({ project: "proj" } as Partial<CogniteClient>);
    const token = jwtFromPayload({
      email: "auth@test.com",
      ext: { email: "auth@test.com", fuid: "fuid-1", ext_group_ids: [] as string[] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);

    function UserProbe() {
      const { user } = useServiceContext();
      return <span data-testid="user-email">{user?.email ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider mockClient={mock}>
        <UserProbe />
      </ServiceProvider>
    );

    expect(screen.getByTestId("user-email")).toHaveTextContent("__none__");

    await waitFor(() => {
      expect(screen.getByTestId("user-email")).toHaveTextContent("auth@test.com");
    });
  });

  it("assigns superuser role when JWT group matches configured name", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "super@test.com",
      ext: { email: "super@test.com", fuid: "fuid-super", ext_group_ids: ["grp-uuid"] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(mock.groups.list).mockResolvedValue([
      { name: "Blueprint Superusers", id: 1, sourceId: "sg-1" },
    ] as never);
    vi.spyOn(AppSettingsService, "load").mockResolvedValue({
      dataModelSettings: {},
      application: {},
      accessControl: { superuserGroupIds: ["Blueprint Superusers"], editorGroupIds: [] },
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function RoleProbe() {
      const { user } = useServiceContext();
      return <span data-testid="role">{user?.role ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <RoleProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("role")).toHaveTextContent("superuser");
    });
  });

  it("assigns editor role via slugified group name match", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "editor@test.com",
      ext: { email: "editor@test.com", fuid: "fuid-ed", ext_group_ids: [] as string[] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(mock.groups.list).mockResolvedValue([
      { name: "Blueprint Editors", id: 2, sourceId: "ed-1" },
    ] as never);
    vi.spyOn(AppSettingsService, "load").mockResolvedValue({
      dataModelSettings: {},
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: ["blueprint-editors"] },
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function RoleProbe() {
      const { user } = useServiceContext();
      return <span data-testid="role">{user?.role ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <RoleProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("role")).toHaveTextContent("editor");
    });
  });

  it("applies devRoleOverride from localStorage in DEV mode", async () => {
    window.localStorage.setItem("blueprint.devRoleOverride", "viewer");
    try {
      const mock = createMockCogniteClient({ project: "proj" });
      const token = jwtFromPayload({
        email: "super@test.com",
        ext: { email: "super@test.com", fuid: "fuid-super", ext_group_ids: ["grp-super"] },
      });
      vi.mocked(mock.authenticate).mockResolvedValue(token);
      vi.spyOn(AppSettingsService, "load").mockResolvedValue({
        dataModelSettings: {},
        application: {},
        accessControl: { superuserGroupIds: ["grp-super"], editorGroupIds: [] },
      });
      vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

      function RoleProbe() {
        const { user } = useServiceContext();
        return <span data-testid="role">{user?.role ?? "__none__"}</span>;
      }

      render(
        <ServiceProvider>
          <RoleProbe />
        </ServiceProvider>
      );

      await waitFor(() => {
        expect(screen.getByTestId("role")).toHaveTextContent("viewer");
      });
      expect(screen.getByTestId("dev-role-preview-badge")).toHaveTextContent(
        "Previewing as viewer"
      );
    } finally {
      window.localStorage.removeItem("blueprint.devRoleOverride");
    }
  });

  it("uses DMS app config access control when available", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "dms@test.com",
      ext: { email: "dms@test.com", fuid: "fuid-dms", ext_group_ids: ["dms-grp"] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(mock.groups.list).mockResolvedValue([]);
    vi.spyOn(AppSettingsService, "load").mockResolvedValue({
      dataModelSettings: {},
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    });
    vi.mocked(BlueprintDMSService.loadAppConfig).mockResolvedValue({
      accessControl: { superuserGroupIds: ["dms-grp"], editorGroupIds: [] },
      dataModelSettings: null,
    });
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function RoleProbe() {
      const { user } = useServiceContext();
      return <span data-testid="role">{user?.role ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <RoleProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("role")).toHaveTextContent("superuser");
    });
  });

  it("resolves user when groups.list fails", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "nogroups@test.com",
      ext: { email: "nogroups@test.com", fuid: "fuid-ng", ext_group_ids: [] as string[] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(mock.groups.list).mockRejectedValue(new Error("groups failed"));
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function UserProbe() {
      const { user } = useServiceContext();
      return <span data-testid="user-email">{user?.email ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <UserProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("user-email")).toHaveTextContent("nogroups@test.com");
    });
  });

  it("keeps children unmounted when authenticate returns no token", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    vi.mocked(mock.authenticate).mockResolvedValue(undefined as unknown as string);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function Consumer() {
      useServiceContext();
      return <span data-testid="mounted">loaded</span>;
    }

    const { container } = render(
      <ServiceProvider>
        <Consumer />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(container).toBeEmptyDOMElement();
    });
  });

  it("provides blueprintService after user authentication completes", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "svc@test.com",
      ext: { email: "svc@test.com", fuid: "fuid-svc", ext_group_ids: [] as string[] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function SvcProbe() {
      const { blueprintService } = useServiceContext();
      return <span data-testid="has-svc">{blueprintService ? "yes" : "no"}</span>;
    }

    render(
      <ServiceProvider>
        <SvcProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("has-svc")).toHaveTextContent("yes");
    });
  });

  it("handles invalid JWT without setting user email", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    vi.mocked(mock.authenticate).mockResolvedValue("invalid-token-format");
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function UserProbe() {
      const { user } = useServiceContext();
      return <span data-testid="user-email">{user?.email ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <UserProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("user-email")).toHaveTextContent("__none__");
    });
  });

  it("normalizes email-only cdf user external id to lowercase", async () => {
    const mock = createMockCogniteClient({ project: "proj" });
    const token = jwtFromPayload({
      email: "MixedCase@Example.com",
      ext: { email: "MixedCase@Example.com", fuid: "fuid-mc", ext_group_ids: [] as string[] },
    });
    vi.mocked(mock.authenticate).mockResolvedValue(token);
    vi.mocked(BlueprintDMSService.ensureBlueprintUser).mockResolvedValue("MixedCase@Example.com");
    vi.mocked(appSdk.useCogniteSdk).mockReturnValue(mock);

    function UserProbe() {
      const { user } = useServiceContext();
      return <span data-testid="cdf-id">{user?.cdfUserExternalId ?? "__none__"}</span>;
    }

    render(
      <ServiceProvider>
        <UserProbe />
      </ServiceProvider>
    );

    await waitFor(() => {
      expect(screen.getByTestId("cdf-id")).toHaveTextContent("mixedcase@example.com");
    });
  });

  it("exposes dmsService on context value", () => {
    const mock = createMockCogniteClient({ project: "p1" } as Partial<CogniteClient>);
    function DmsProbe() {
      const { dmsService } = useServiceContext();
      return <span data-testid="has-dms">{dmsService ? "yes" : "no"}</span>;
    }
    render(
      <ServiceProvider mockClient={mock}>
        <DmsProbe />
      </ServiceProvider>
    );
    expect(screen.getByTestId("has-dms")).toHaveTextContent("yes");
  });

  it("leaves blueprintService undefined until user is resolved", () => {
    const mock = createMockCogniteClient({ project: "p1" } as Partial<CogniteClient>);
    function SvcProbe() {
      const { blueprintService } = useServiceContext();
      return <span data-testid="has-svc">{blueprintService ? "yes" : "no"}</span>;
    }
    render(
      <ServiceProvider mockClient={mock}>
        <SvcProbe />
      </ServiceProvider>
    );
    expect(screen.getByTestId("has-svc")).toHaveTextContent("no");
  });
});
