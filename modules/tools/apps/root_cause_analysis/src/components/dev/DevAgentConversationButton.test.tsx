import { act, fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { DevAgentConversationButton } from "@/components/dev/DevAgentConversationButton";
import { isDevMode } from "@/utils/isDevMode";

// Controls dev-mode flag to test both dev and non-dev rendering branches
vi.mock("@/utils/isDevMode", () => ({
	isDevMode: vi.fn(() => true),
}));

const sampleConversation = [
	{
		role: "user" as const,
		content: { type: "text" as const, text: "Find evidence" },
	},
	{
		role: "agent" as const,
		content: { type: "text" as const, text: '{"files":[]}' },
	},
];

describe(DevAgentConversationButton.name, () => {
	it("renders nothing in production mode even when conversation is non-empty (RCA-11)", () => {
		vi.mocked(isDevMode).mockReturnValueOnce(false);
		const { container } = render(
			<DevAgentConversationButton
				conversation={sampleConversation}
				title="Test conversation"
			/>
		);

		expect(container).toBeEmptyDOMElement();
	});

	it("renders nothing when conversation is empty", () => {
		const { container } = render(
			<DevAgentConversationButton conversation={[]} title="Test conversation" />
		);

		expect(container).toBeEmptyDOMElement();
	});

	it("opens a dialog with a collapsible JSON viewer", async () => {
		const user = userEvent.setup();

		render(
			<DevAgentConversationButton
				conversation={sampleConversation}
				title="Data retrieval conversation"
			/>
		);

		await user.click(
			screen.getByRole("button", { name: /conversation json/i })
		);

		expect(screen.getByRole("dialog")).toBeInTheDocument();
		expect(screen.getByText("Data retrieval conversation")).toBeInTheDocument();
		expect(screen.getByText("Array(2)")).toBeInTheDocument();
		expect(screen.getByText(/Find evidence/)).toBeInTheDocument();
	});

	it("copies the formatted JSON to the clipboard", async () => {
		const user = userEvent.setup();
		const writeText = vi.fn(async () => undefined);
		vi.stubGlobal("navigator", { clipboard: { writeText } });

		render(
			<DevAgentConversationButton
				conversation={sampleConversation}
				title="Data retrieval conversation"
			/>
		);

		await user.click(
			screen.getByRole("button", { name: /conversation json/i })
		);
		await user.click(screen.getByRole("button", { name: /^copy$/i }));

		expect(writeText).toHaveBeenCalledWith(
			expect.stringContaining('"role": "user"')
		);
		expect(screen.getByRole("button", { name: /copied/i })).toBeInTheDocument();
	});

	it("clears the copy-reset timeout on unmount", async () => {
		vi.useFakeTimers();
		const consoleErrorSpy = vi
			.spyOn(console, "error")
			.mockImplementation(() => undefined);
		const writeText = vi.fn(async () => undefined);
		vi.stubGlobal("navigator", { clipboard: { writeText } });

		try {
			const { unmount } = render(
				<DevAgentConversationButton
					conversation={sampleConversation}
					title="Data retrieval conversation"
				/>
			);

			fireEvent.click(
				screen.getByRole("button", { name: /conversation json/i })
			);
			await act(async () => {
				fireEvent.click(screen.getByRole("button", { name: /^copy$/i }));
				await Promise.resolve();
			});
			expect(
				screen.getByRole("button", { name: /copied/i })
			).toBeInTheDocument();

			expect(vi.getTimerCount()).toBe(1);

			unmount();

			expect(vi.getTimerCount()).toBe(0);
			vi.advanceTimersByTime(2500);
			expect(consoleErrorSpy).not.toHaveBeenCalled();
		} finally {
			consoleErrorSpy.mockRestore();
			vi.useRealTimers();
		}
	});

	it("clears any previous pending timeout when Copy is clicked again", async () => {
		vi.useFakeTimers();
		const clearTimeoutSpy = vi.spyOn(window, "clearTimeout");
		const writeText = vi.fn(async () => undefined);
		vi.stubGlobal("navigator", { clipboard: { writeText } });

		try {
			render(
				<DevAgentConversationButton
					conversation={sampleConversation}
					title="Data retrieval conversation"
				/>
			);

			fireEvent.click(
				screen.getByRole("button", { name: /conversation json/i })
			);
			await act(async () => {
				fireEvent.click(screen.getByRole("button", { name: /^copy$/i }));
				await Promise.resolve();
			});
			expect(
				screen.getByRole("button", { name: /copied/i })
			).toBeInTheDocument();

			await act(async () => {
				fireEvent.click(screen.getByRole("button", { name: /copied/i }));
				await Promise.resolve();
			});
			expect(writeText).toHaveBeenCalledTimes(2);

			expect(clearTimeoutSpy).toHaveBeenCalledTimes(1);
			expect(vi.getTimerCount()).toBe(1);
		} finally {
			clearTimeoutSpy.mockRestore();
			vi.useRealTimers();
		}
	});

	it("closes the dialog from the close button and backdrop", async () => {
		const user = userEvent.setup();

		render(
			<DevAgentConversationButton
				conversation={sampleConversation}
				title="Data retrieval conversation"
			/>
		);

		await user.click(
			screen.getByRole("button", { name: /conversation json/i })
		);
		expect(screen.getByRole("dialog")).toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: "Close" }));
		expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
	});
});

describe("dialog keyboard controls", () => {
	beforeEach(() => {
		vi.spyOn(document.documentElement, "clientWidth", "get").mockReturnValue(
			1600
		);
		vi.spyOn(document.documentElement, "clientHeight", "get").mockReturnValue(
			1000
		);
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	async function openDialog() {
		const user = userEvent.setup();
		render(
			<DevAgentConversationButton
				conversation={sampleConversation}
				title="Test conversation"
			/>
		);
		await user.click(
			screen.getByRole("button", { name: /conversation json/i })
		);
		return screen.getByRole("dialog");
	}

	it("resizes the width with the arrow keys on the width handle", async () => {
		const dialog = await openDialog();
		const before = Number.parseInt(dialog.style.width, 10);
		const handle = screen.getByRole("button", { name: "Resize dialog width" });

		fireEvent.keyDown(handle, { key: "ArrowRight" });
		expect(dialog.style.width).toBe(`${before + 16}px`);

		fireEvent.keyDown(handle, { key: "ArrowLeft" });
		expect(dialog.style.width).toBe(`${before}px`);
	});

	it("resizes the height with the arrow keys on the height handle", async () => {
		const dialog = await openDialog();
		const before = Number.parseInt(dialog.style.height, 10);

		fireEvent.keyDown(
			screen.getByRole("button", { name: "Resize dialog height" }),
			{ key: "ArrowDown" }
		);

		expect(dialog.style.height).toBe(`${before + 16}px`);
	});

	it("resizes both dimensions from the corner handle", async () => {
		const dialog = await openDialog();
		const width = Number.parseInt(dialog.style.width, 10);
		const height = Number.parseInt(dialog.style.height, 10);
		const handle = screen.getByRole("button", { name: "Resize dialog" });

		fireEvent.keyDown(handle, { key: "ArrowDown" });
		fireEvent.keyDown(handle, { key: "ArrowRight" });

		expect(dialog.style.width).toBe(`${width + 16}px`);
		expect(dialog.style.height).toBe(`${height + 16}px`);
	});

	it("moves the dialog with the arrow keys on the title handle", async () => {
		const dialog = await openDialog();
		const left = Number.parseInt(dialog.style.left, 10);

		fireEvent.keyDown(
			screen.getByRole("button", { name: "Test conversation" }),
			{ key: "ArrowLeft" }
		);

		expect(dialog.style.left).toBe(`${left - 16}px`);
	});
});
