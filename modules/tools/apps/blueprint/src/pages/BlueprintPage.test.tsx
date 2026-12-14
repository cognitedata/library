import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import { BlueprintRoute } from "@/pages/BlueprintRoute";
import { makeBlueprintDefinition, makeBlueprintReference } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

// Route page component; stubbed to isolate shell wrapper without mounting inner canvas.
vi.mock("@/Blueprint/pages/BlueprintPage", () => ({
  default: () => <div data-testid="blueprint-inner">BlueprintInnerStub</div>,
}));

// Consumed via direct provider import; pass-through avoids full canvas context initialization.
vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  BlueprintProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

// The route reads the open blueprint id from navigation; stubbed to avoid mounting the URL-backed provider.
vi.mock("@/contexts/NavigationContext", async () => {
  const actual = await vi.importActual<typeof import("@/contexts/NavigationContext")>(
    "@/contexts/NavigationContext"
  );
  return {
    ...actual,
    useNavigation: () => ({
      navigate: vi.fn(),
      currentPage: "blueprint" as const,
      activeBlueprintId: "bp-1",
    }),
  };
});

describe("BlueprintRoute (shell)", () => {
  it("renders stubbed inner blueprint content", async () => {
    renderWithProviders(<BlueprintRoute />, {
      blueprintService: {
        load: vi.fn().mockResolvedValue({
          definition: makeBlueprintDefinition(),
          reference: makeBlueprintReference(),
        }),
      } as unknown as IBlueprintService,
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "u@test.com", role: "editor" },
    });
    expect(await screen.findByTestId("blueprint-inner")).toBeInTheDocument();
  });
});
