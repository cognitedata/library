import { CogniteOrnate } from "@/ornate/ornate";
import { LockControl } from "@/ornate/react/components/context-menu/controls/lock-control";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { fireEvent, render, screen } from "@testing-library/react";
import Konva from "konva";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { AttachmentSelector } from "./AttachmentSelector";

describe("item attachment controls", () => {
  let ornate: CogniteOrnate;
  let node: Konva.Rect;
  let sheet: Konva.Group;
  beforeEach(() => {
    mountOrnateContainer("attachment-controls");
    ornate = new CogniteOrnate({ container: "#attachment-controls" });
    sheet = new Konva.Group({ id: "sheet", type: "FILE_URL", fileName: "Pump diagram" });
    node = new Konva.Rect({ id: "item", type: "RECT", groupId: "sheet" });
    ornate.layers.main.add(sheet, node);
    ornate.history.rebase();
  });
  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });
  it("shows a document annotation's named sheet and explains the disabled selector", () => {
    node.setAttr("parentFileId", "sheet");
    render(<AttachmentSelector ornate={ornate} node={node} canEdit />);
    expect(screen.getByText("Attached to")).toBeTruthy();
    expect(screen.getByText("Pump diagram").closest("[data-disabled-reason]")).toHaveAttribute(
      "data-disabled-reason",
      "Annotation boxes belong to their sheet"
    );
  });
  it("keeps the full width, disabled, with the sheet's name and the lock reason for a locked item", () => {
    node.setAttr("locked", true);
    const { container } = render(<AttachmentSelector ornate={ornate} node={node} canEdit />);
    const holder = screen.getByText("Pump diagram").closest("[data-disabled-reason]");
    expect(holder).toHaveAttribute("data-disabled-reason", "Locked — unlock to edit");
    expect(holder).toHaveClass("w-full");
    expect(container.firstElementChild).toHaveClass("w-full");
  });
  it("keeps the select full width, truncating the label, both unattached and attached", () => {
    const { container, rerender } = render(
      <AttachmentSelector ornate={ornate} node={node} canEdit />
    );
    const root = () => container.querySelector('[data-cogs-stub="Select"]') as HTMLElement;
    const expectFull = () => {
      expect(root()).toHaveClass("block", "w-full", "min-w-0", "max-w-full");
      expect(root().className).toContain("[&_.cogs-select__single-value]:truncate");
      expect(root().className).toContain("[&_.cogs-select__value-container]:min-w-0");
    };
    expectFull();
    expect(screen.getByText("Pump diagram")).toBeTruthy();

    node.setAttr("groupId", undefined);
    rerender(<AttachmentSelector ornate={ornate} node={node} canEdit />);
    expectFull();
  });
  it("lists sheets by document name and page with the page in the label, Not attached first", () => {
    const add = (id: string, fileName: string, extra: Record<string, unknown> = {}) =>
      ornate.layers.main.add(new Konva.Group({ id, type: "FILE_URL", fileName, ...extra }));
    add("b2", "PS7_SFD_CMD_Rev1.pdf", { pageNumber: 2, PDFMaxPages: 3 });
    add("b1", "PS7_SFD_CMD_Rev1.pdf", { pageNumber: 1, PDFMaxPages: 3 });
    add("a10", "Plan 10.pdf");
    add("a2", "Plan 2.pdf");
    render(<AttachmentSelector ornate={ornate} node={node} canEdit />);
    fireEvent.click(screen.getByRole("button", { name: "Pump diagram" }));
    const labels = screen.getAllByRole("option").map((o) => o.textContent);
    expect(labels).toEqual([
      "Not attached",
      "Plan 2.pdf",
      "Plan 10.pdf",
      "PS7_SFD_CMD_Rev1.pdf (page 1)",
      "PS7_SFD_CMD_Rev1.pdf (page 2)",
      "Pump diagram",
    ]);
  });
  it("offers Lock and Unlock in the toolbar and reflects sheet locks", () => {
    const { rerender } = render(<LockControl instance={ornate} nodes={[node]} />);
    fireEvent.click(screen.getByRole("button", { name: "Lock" }));
    expect(node.attrs.locked).toBe(true);
    fireEvent.click(screen.getByRole("button", { name: "Unlock" }));
    expect(node.attrs.locked).toBe(false);
    sheet.setAttr("locked", true);
    rerender(<LockControl instance={ornate} nodes={[node]} />);
    expect(screen.getByRole("button", { name: "Unlock" })).toBeDisabled();
  });
});
