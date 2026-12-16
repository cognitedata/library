import {
  BlueprintShareModal,
  profileOptionsForSharePicker,
} from "@/Blueprint/components/BlueprintShareModal/BlueprintShareModal";
import type { BlueprintReference } from "@/Blueprint/typings";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

const showToastMock = vi.fn();

// Consumed via direct hook import; stubbed to assert toast notifications without full toast UI.
vi.mock("@/components/Toast", () => ({
  useToast: () => ({ showToast: showToastMock }),
}));

// Consumed via direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/ProfilesContext", () => ({
  useProfilesMap: () =>
    new Map([
      ["alice@example.com", "Alice"],
      ["bob@example.com", "Bob"],
    ]),
  resolveProfileDisplayName: (email: string, map: Map<string, string>) =>
    map.get(email.toLowerCase()) ?? email,
}));

// Consumed via direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/NavigationContext", () => ({
  useNavigation: () => ({
    buildBlueprintShareUrl: (blueprintId: string) =>
      `https://acme.fusion.cognite.com/acme-dev/custom-apps/development/blueprint/3001?cluster=az-eastus-1.cognitedata.com&workspace=flows&customAppInternalState=${encodeURIComponent(JSON.stringify({ page: "blueprint", blueprintId }))}`,
  }),
}));

function makeBlueprint(overrides: Partial<BlueprintReference> = {}): BlueprintReference {
  return {
    externalId: "bp-1",
    name: "Test Blueprint",
    lastOpened: Date.now(),
    createdBy: { email: "owner@example.com", role: "editor" },
    accessRights: [],
    ...overrides,
  };
}

const ownerShareProps = {
  canManageVisibility: true,
  canRemovePeople: true,
  canAddPeople: true,
};

const addedUserShareProps = {
  canManageVisibility: false,
  canRemovePeople: false,
  canAddPeople: true,
};

describe("profileOptionsForSharePicker", () => {
  const profileMap = new Map([
    ["alice@example.com", "Alice"],
    ["bob@example.com", "Bob"],
    ["owner@example.com", "Owner"],
  ]);

  it("excludes owner and existing access rights", () => {
    const options = profileOptionsForSharePicker(
      profileMap,
      [{ email: "alice@example.com", access: "READ" }],
      "owner@example.com"
    );
    expect(options.map((o) => o.value)).toEqual(["bob@example.com"]);
  });
});

describe("BlueprintShareModal", () => {
  it("shows Fusion share URL with blueprintId", () => {
    render(
      <BlueprintShareModal
        visible
        blueprint={makeBlueprint()}
        ownerEmail="owner@example.com"
        {...ownerShareProps}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={vi.fn()}
      />
    );

    const linkInput = screen.getByLabelText("Blueprint share link") as HTMLInputElement;
    expect(linkInput.value).toContain("fusion.cognite.com");
    expect(linkInput.value).toContain("customAppInternalState=");
    expect(linkInput.value).not.toContain("localhost");
  });

  it("copies the Fusion share URL when Copy is clicked", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.spyOn(navigator.clipboard, "writeText").mockImplementation(writeText);

    render(
      <BlueprintShareModal
        visible
        blueprint={makeBlueprint()}
        ownerEmail="owner@example.com"
        {...ownerShareProps}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={vi.fn()}
      />
    );

    fireEvent.click(screen.getByRole("button", { name: "Copy link" }));

    await waitFor(() => {
      expect(writeText).toHaveBeenCalledWith(expect.stringContaining("customAppInternalState="));
      expect(showToastMock).toHaveBeenCalledWith(expect.objectContaining({ title: "Link copied" }));
    });
  });

  it("owner can add users and remove access", () => {
    const onBlueprintChange = vi.fn();
    const blueprint = makeBlueprint({
      accessRights: [{ email: "alice@example.com", access: "READ", name: "Alice" }],
    });

    render(
      <BlueprintShareModal
        visible
        blueprint={blueprint}
        ownerEmail="owner@example.com"
        {...ownerShareProps}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={onBlueprintChange}
      />
    );

    expect(screen.getByRole("button", { name: "Add" })).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Remove access for alice@example.com" })
    ).toBeInTheDocument();
  });

  it("added user can add but not remove or change visibility", () => {
    const blueprint = makeBlueprint({
      accessRights: [{ email: "alice@example.com", access: "WRITE", name: "Alice" }],
    });

    render(
      <BlueprintShareModal
        visible
        blueprint={blueprint}
        ownerEmail="owner@example.com"
        {...addedUserShareProps}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={vi.fn()}
      />
    );

    expect(document.querySelector('[data-disabled-reason="Owner only"]')).toBeTruthy();
    expect(screen.getByRole("button", { name: "Add" })).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Remove access for alice@example.com" })
    ).not.toBeInTheDocument();
    expect(screen.getByText("Can edit")).toBeInTheDocument();
  });

  it("read-only user sees no management controls", () => {
    const blueprint = makeBlueprint({
      accessRights: [{ email: "alice@example.com", access: "READ", name: "Alice" }],
    });

    render(
      <BlueprintShareModal
        visible
        blueprint={blueprint}
        ownerEmail="owner@example.com"
        canManageVisibility={false}
        canRemovePeople={false}
        canAddPeople={false}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={vi.fn()}
      />
    );

    expect(screen.queryByRole("button", { name: "Add" })).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Remove access for alice@example.com" })
    ).not.toBeInTheDocument();
  });

  it("shows the visibility by name, not as an all-caps value", () => {
    render(
      <BlueprintShareModal
        visible
        blueprint={makeBlueprint({ visibility: "PRIVATE" })}
        ownerEmail="owner@example.com"
        {...ownerShareProps}
        onCancel={vi.fn()}
        onSave={vi.fn()}
        onBlueprintChange={vi.fn()}
      />
    );
    expect(screen.getByRole("button", { name: "Private" })).toBeInTheDocument();
    expect(screen.queryByText("PRIVATE")).toBeNull();
  });

  it("calls onSave with updated access rights", () => {
    const onSave = vi.fn();
    const blueprint = makeBlueprint({
      accessRights: [{ email: "alice@example.com", access: "READ", name: "Alice" }],
      visibility: "PRIVATE",
    });

    render(
      <BlueprintShareModal
        visible
        blueprint={blueprint}
        ownerEmail="owner@example.com"
        {...ownerShareProps}
        onCancel={vi.fn()}
        onSave={onSave}
        onBlueprintChange={vi.fn()}
      />
    );

    fireEvent.click(screen.getByRole("button", { name: "Save" }));
    expect(onSave).toHaveBeenCalledWith(blueprint);
  });
});
