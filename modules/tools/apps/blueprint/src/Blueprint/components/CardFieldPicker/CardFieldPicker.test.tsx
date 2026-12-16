import {
  CARD_SECTION_KEYS,
  RULE_DETAIL_KEYS,
  TIMESERIES_CARD_SECTION_FIELDS,
  buildCardFieldGroups,
} from "@/Blueprint/utils/card-field-groups";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  CardFieldPicker,
  CardFieldPickerToggle,
  NO_MATCHING_FIELDS_REASON,
} from "./CardFieldPicker";

describe("CardFieldPicker", () => {
  const onToggle = vi.fn();
  const onClose = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("renders available field keys with default title", () => {
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["assetClass", "description"]}
        visibleKeys={["assetClass"]}
        onToggle={onToggle}
        onClose={onClose}
      />
    );
    expect(screen.getByText("Visible fields")).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Asset Class" })).toBeChecked();
    expect(screen.getByRole("checkbox", { name: "Description" })).not.toBeChecked();
    expect(screen.queryByRole("group")).not.toBeInTheDocument();
  });

  it("shows empty state when search matches no fields", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["assetClass"]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
      />
    );
    await user.type(screen.getByPlaceholderText("Search fields..."), "nomatch");
    expect(screen.getByText("No fields match your search")).toBeInTheDocument();
  });

  it("says there are no fields, not that the search matched none, when there are none", () => {
    renderWithProviders(
      <CardFieldPicker availableKeys={[]} visibleKeys={[]} onToggle={onToggle} onClose={onClose} />
    );
    expect(screen.getByText("No fields available")).toBeInTheDocument();
    expect(screen.queryByText("No fields match your search")).not.toBeInTheDocument();
  });

  it("shows a load error with Retry", async () => {
    const user = userEvent.setup();
    const onRetry = vi.fn();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={[]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
        error
        onRetry={onRetry}
      />
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Couldn't load fields");
    expect(screen.queryByText("No fields available")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledOnce();
  });

  it("keeps the fields it has under a load error", () => {
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["tag"]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
        error
      />
    );
    expect(screen.getByRole("alert")).toHaveTextContent("Couldn't load fields");
    expect(screen.queryByRole("button", { name: "Retry" })).not.toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Tag" })).toBeInTheDocument();
  });

  it("disables a field that can't be toggled and says why", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["name", "status"]}
        visibleKeys={["name"]}
        onToggle={onToggle}
        onClose={onClose}
        disabledReasonForKey={(key) =>
          key === "name" ? "At least one column must stay visible" : undefined
        }
      />
    );
    const name = screen.getByRole("checkbox", { name: "Name" });
    expect(name).toBeDisabled();
    expect(name).toBeChecked();
    expect(name.closest("[data-disabled-reason]")).toHaveAttribute(
      "data-disabled-reason",
      "At least one column must stay visible"
    );
    await user.click(name);
    expect(onToggle).not.toHaveBeenCalled();
    expect(screen.getByRole("checkbox", { name: "Status" })).toBeEnabled();
  });

  it("filters fields by search query", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["assetClass", "tag"]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
        labelForKey={(key) => (key === "assetClass" ? "Asset class" : key)}
      />
    );
    await user.type(screen.getByPlaceholderText("Search fields..."), "asset class");
    expect(screen.getByText("Asset class")).toBeInTheDocument();
    expect(screen.queryByText("tag")).not.toBeInTheDocument();
  });

  it("calls onToggle when checkbox is changed", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={["tag"]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
      />
    );
    await user.click(screen.getByRole("checkbox"));
    expect(onToggle).toHaveBeenCalledWith("tag");
  });

  it("calls onClose when close button is clicked", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker
        availableKeys={[]}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={onClose}
        title="Custom title"
        searchPlaceholder="Find fields"
      />
    );
    expect(screen.getByText("Custom title")).toBeInTheDocument();
    expect(screen.getByPlaceholderText("Find fields")).toBeInTheDocument();
    await user.click(screen.getByTitle("Close"));
    expect(onClose).toHaveBeenCalled();
  });
});

describe("CardFieldPicker with groups", () => {
  const onToggle = vi.fn();
  const groups = buildCardFieldGroups(
    ["description", "assetClass"],
    (key) => (key === "assetClass" ? "Asset class" : "Description"),
    TIMESERIES_CARD_SECTION_FIELDS
  );

  beforeEach(() => {
    vi.clearAllMocks();
  });

  function renderGroupedPicker(
    visibleKeys: string[] = [],
    extra: Partial<React.ComponentProps<typeof CardFieldPicker>> = {}
  ) {
    return renderWithProviders(
      <CardFieldPicker
        groups={groups}
        visibleKeys={visibleKeys}
        onToggle={onToggle}
        onClose={vi.fn()}
        {...extra}
      />
    );
  }

  const tab = (name: string) => screen.getByRole("tab", { name });
  const tabNames = () => screen.getAllByRole("tab").map((t) => t.textContent);
  const searchBox = () => screen.getByPlaceholderText("Search fields...");

  it("keeps the same tabs, with the same labels, while searching", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    expect(tabNames()).toEqual(["Properties", "Sections", "Rules"]);
    await user.type(searchBox(), "descr");
    expect(tabNames()).toEqual(["Properties", "Sections", "Rules"]);
    await user.type(searchBox(), "zzz");
    expect(tabNames()).toEqual(["Properties", "Sections", "Rules"]);
  });

  it("shows one tab per group and only the chosen tab's fields", async () => {
    const user = userEvent.setup();
    renderGroupedPicker(["assetClass", CARD_SECTION_KEYS.trend, RULE_DETAIL_KEYS.basis]);

    expect(tab("Properties")).toHaveAttribute("aria-selected", "true");
    const properties = screen.getByRole("group", { name: "Properties" });
    expect(within(properties).getByRole("checkbox", { name: "Asset class" })).toBeChecked();
    expect(within(properties).getByRole("checkbox", { name: "Description" })).not.toBeChecked();
    expect(screen.queryByRole("group", { name: "Sections" })).not.toBeInTheDocument();

    await user.click(tab("Sections"));
    expect(screen.queryByRole("group", { name: "Properties" })).not.toBeInTheDocument();
    const sections = screen.getByRole("group", { name: "Sections" });
    expect(within(sections).getByRole("checkbox", { name: "Trend" })).toBeChecked();
    expect(within(sections).getByRole("checkbox", { name: "Latest value" })).not.toBeChecked();

    await user.click(tab("Rules"));
    const ruleDetails = screen.getByRole("group", { name: "Rules" });
    expect(within(ruleDetails).getByRole("checkbox", { name: "Basis" })).toBeChecked();
    expect(within(ruleDetails).getAllByRole("checkbox")).toHaveLength(5);
  });

  it("says which card it changes and what the choices do", () => {
    renderGroupedPicker([], {
      subject: "Asset card · CogniteAsset",
      description: "Choose what this card shows.",
    });
    expect(screen.getByText("Visible fields")).toBeInTheDocument();
    expect(screen.getByText("Asset card · CogniteAsset")).toBeInTheDocument();
    expect(screen.getByText("Choose what this card shows.")).toBeInTheDocument();
  });

  it("omits the subject and description when none is given", () => {
    renderGroupedPicker();
    expect(screen.queryByText(/Choose what/)).not.toBeInTheDocument();
    expect(screen.queryByText(/ · /)).not.toBeInTheDocument();
  });

  it("hides tabs without any field", () => {
    renderWithProviders(
      <CardFieldPicker
        groups={buildCardFieldGroups([], () => "", TIMESERIES_CARD_SECTION_FIELDS)}
        visibleKeys={[]}
        onToggle={onToggle}
        onClose={vi.fn()}
      />
    );
    expect(screen.queryByRole("tab", { name: "Properties" })).not.toBeInTheDocument();
    expect(tab("Sections")).toBeInTheDocument();
    expect(tab("Rules")).toBeInTheDocument();
    expect(screen.getByRole("group", { name: "Sections" })).toBeInTheDocument();
  });

  it("searches across tabs: disables tabs without a match and shows the first match", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    await user.click(tab("Sections"));

    await user.type(searchBox(), "descr");

    expect(tab("Properties")).toBeEnabled();
    expect(tab("Rules")).toBeEnabled();
    expect(tab("Sections")).toBeDisabled();
    expect(tab("Sections").closest("[data-disabled-reason]")).toHaveAttribute(
      "data-disabled-reason",
      NO_MATCHING_FIELDS_REASON
    );
    // The chosen tab (Sections) has no match, so the first tab with matches is shown.
    expect(tab("Properties")).toHaveAttribute("aria-selected", "true");
    expect(screen.getAllByRole("checkbox")).toHaveLength(1);

    await user.click(tab("Rules"));
    expect(screen.getByRole("group", { name: "Rules" })).toBeInTheDocument();

    await user.clear(searchBox());
    expect(tab("Sections")).toBeEnabled();
    expect(tab("Rules")).toHaveAttribute("aria-selected", "true");

    await user.type(searchBox(), "zzz");
    expect(screen.queryByRole("group")).not.toBeInTheDocument();
    for (const name of ["Properties", "Sections", "Rules"]) expect(tab(name)).toBeDisabled();
    expect(screen.getByText("No fields match your search")).toBeInTheDocument();
  });

  it("goes back to the chosen tab when the search is cleared", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    await user.click(tab("Sections"));
    await user.type(searchBox(), "descr");
    expect(tab("Properties")).toHaveAttribute("aria-selected", "true");
    await user.clear(searchBox());
    expect(tab("Sections")).toHaveAttribute("aria-selected", "true");
  });

  it("moves between tabs with the arrow keys, skipping tabs without a match", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    tab("Properties").focus();
    await user.keyboard("{ArrowRight}");
    expect(tab("Sections")).toHaveAttribute("aria-selected", "true");
    expect(tab("Sections")).toHaveFocus();
    await user.keyboard("{End}");
    expect(tab("Rules")).toHaveAttribute("aria-selected", "true");
    await user.keyboard("{ArrowRight}");
    expect(tab("Properties")).toHaveAttribute("aria-selected", "true");

    await user.type(searchBox(), "descr");
    tab("Properties").focus();
    await user.keyboard("{ArrowRight}");
    expect(tab("Rules")).toHaveAttribute("aria-selected", "true");
  });

  it("keeps arrow keys on the tabs from reaching the canvas", () => {
    const onKeyDown = vi.fn();
    renderWithProviders(
      <div onKeyDown={onKeyDown}>
        <CardFieldPicker
          groups={buildCardFieldGroups(
            ["description"],
            () => "Description",
            TIMESERIES_CARD_SECTION_FIELDS
          )}
          visibleKeys={[]}
          onToggle={vi.fn()}
          onClose={vi.fn()}
        />
      </div>
    );
    fireEvent.keyDown(tab("Properties"), { key: "ArrowRight" });
    expect(onKeyDown).not.toHaveBeenCalled();
  });

  it("searches labels, not the internal rule: and section: keys", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    await user.type(searchBox(), "section");
    expect(screen.getByText("No fields match your search")).toBeInTheDocument();
    await user.clear(searchBox());
    await user.type(searchBox(), "rule:");
    expect(screen.getByText("No fields match your search")).toBeInTheDocument();
  });

  it("says which group a field with a shared label belongs to", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    await user.type(searchBox(), "description");
    expect(tab("Properties")).toBeEnabled();
    expect(tab("Rules")).toBeEnabled();
    expect(screen.getByText("Description")).toHaveAttribute("title", "description");
    await user.click(tab("Rules"));
    expect(screen.getByText("Description")).toHaveAttribute("title", "Rule detail: Description");
  });

  it("shows the only matching group's tab, with the others disabled", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    await user.type(searchBox(), "latest");
    expect(tab("Sections")).toHaveAttribute("aria-selected", "true");
    expect(tab("Properties")).toBeDisabled();
    expect(tab("Rules")).toBeDisabled();
    expect(screen.getByRole("group", { name: "Sections" })).toBeInTheDocument();
    expect(screen.getByRole("checkbox", { name: "Latest value" })).toBeInTheDocument();
  });

  it("toggles fields of every tab by key", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();

    await user.click(
      within(screen.getByRole("group", { name: "Properties" })).getByRole("checkbox", {
        name: "Description",
      })
    );
    await user.click(tab("Sections"));
    await user.click(screen.getByRole("checkbox", { name: "Applied rules" }));
    await user.click(tab("Rules"));
    await user.click(screen.getByRole("checkbox", { name: "Units" }));

    expect(onToggle.mock.calls).toEqual([
      ["description"],
      [CARD_SECTION_KEYS.appliedRules],
      [RULE_DETAIL_KEYS.units],
    ]);
  });

  it("shows property identifiers but not internal keys on hover", async () => {
    const user = userEvent.setup();
    renderGroupedPicker();
    expect(screen.getByText("Asset class")).toHaveAttribute("title", "assetClass");
    await user.click(tab("Sections"));
    expect(screen.getByText("Trend")).toHaveAttribute("title", "Section: Trend");
  });
});

describe("CardFieldPicker sections", () => {
  it("rules the top section off from the card fields", () => {
    renderWithProviders(
      <CardFieldPicker
        title="Customize"
        topSection={<section aria-label="On the tag">On the tag</section>}
        fieldsHeading="Card fields"
        availableKeys={["description"]}
        visibleKeys={[]}
        onToggle={vi.fn()}
        onClose={vi.fn()}
      />
    );
    const top = screen.getByTestId("card-field-picker-top-section");
    expect(within(top).getByRole("region", { name: "On the tag" })).toBeInTheDocument();
    expect(getComputedStyle(top).borderBottomStyle).toBe("solid");
    // The fields heading comes after the ruled-off section, not inside it.
    const heading = screen.getByRole("heading", { name: "Card fields" });
    expect(top.contains(heading)).toBe(false);
    expect(top.compareDocumentPosition(heading) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
  });

  it("has no section or rule when there is nothing above the fields", () => {
    renderWithProviders(
      <CardFieldPicker
        title="Customize"
        topSection={null}
        fieldsHeading="Card fields"
        availableKeys={["description"]}
        visibleKeys={[]}
        onToggle={vi.fn()}
        onClose={vi.fn()}
      />
    );
    expect(screen.queryByTestId("card-field-picker-top-section")).not.toBeInTheDocument();
  });
});

describe("CardFieldPickerToggle", () => {
  it("calls onClick with default title", async () => {
    const user = userEvent.setup();
    const onClick = vi.fn();
    renderWithProviders(<CardFieldPickerToggle onClick={onClick} />);
    await user.click(screen.getByLabelText("Choose visible fields"));
    expect(onClick).toHaveBeenCalled();
  });
});

describe("CardFieldPicker tabs fit the card", () => {
  const groups = buildCardFieldGroups(
    ["description", "assetClass"],
    (key) => (key === "assetClass" ? "Asset class" : "Description"),
    TIMESERIES_CARD_SECTION_FIELDS
  );

  it("labels each tab with its group's name only, searching or not", async () => {
    const user = userEvent.setup();
    renderWithProviders(
      <CardFieldPicker groups={groups} visibleKeys={[]} onToggle={vi.fn()} onClose={vi.fn()} />
    );
    await user.type(screen.getByPlaceholderText("Search fields..."), "a");
    expect(screen.getAllByRole("tab").map((t) => t.textContent)).toEqual([
      "Properties",
      "Sections",
      "Rules",
    ]);
  });

  it("sizes tabs to their labels in a row that never scrolls or ellipsizes", () => {
    renderWithProviders(
      <CardFieldPicker groups={groups} visibleKeys={[]} onToggle={vi.fn()} onClose={vi.fn()} />
    );
    const rules = [...document.querySelectorAll("style")]
      .map((style) => style.textContent ?? "")
      .join("\n");
    expect(rules).toMatch(/flex:\s*1 1 auto/);
    expect(rules).toMatch(/white-space:\s*nowrap/);
    expect(rules).not.toMatch(/overflow-x:\s*auto/);
  });
});
