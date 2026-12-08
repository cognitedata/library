import { render, screen } from "@testing-library/react";
import DOMPurify from "dompurify";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { OutlookMessageRenderer } from "./OutlookMessageRenderer";
import { parseOutlookMsg } from "./parseOutlookMsg";

// Isolates renderer unit test from binary MSG parsing
vi.mock("./parseOutlookMsg", () => ({
	parseOutlookMsg: vi.fn(),
}));

const mockParseOutlookMsg = vi.mocked(parseOutlookMsg);

describe(OutlookMessageRenderer.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("renders loading state initially", () => {
		// Stub fetch to hang indefinitely
		const mockFetch = vi.fn().mockReturnValue(new Promise(() => {}));
		vi.stubGlobal("fetch", mockFetch);

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);
		expect(screen.getByText("Loading email...")).toBeInTheDocument();

		vi.unstubAllGlobals();
	});

	it("renders custom loading state if provided", () => {
		const mockFetch = vi.fn().mockReturnValue(new Promise(() => {}));
		vi.stubGlobal("fetch", mockFetch);

		render(
			<OutlookMessageRenderer
				url="https://cdf.test/email.msg"
				renderLoading={() => (
					<div data-testid="custom-loader">Custom Loading Email</div>
				)}
			/>
		);
		expect(screen.getByTestId("custom-loader")).toBeInTheDocument();

		vi.unstubAllGlobals();
	});

	it("renders error state if fetch fails", async () => {
		const mockFetch = vi.fn().mockRejectedValue(new Error("Failed to fetch"));
		vi.stubGlobal("fetch", mockFetch);

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);

		const errNode = await screen.findByText(
			"Failed to load email: Failed to fetch"
		);
		expect(errNode).toBeInTheDocument();

		vi.unstubAllGlobals();
	});

	it("renders custom error view if fetch fails and renderError is provided", async () => {
		const mockFetch = vi.fn().mockRejectedValue(new Error("Failed to fetch"));
		vi.stubGlobal("fetch", mockFetch);

		render(
			<OutlookMessageRenderer
				url="https://cdf.test/email.msg"
				renderError={(err) => <div data-testid="custom-err">{err.message}</div>}
			/>
		);

		const errNode = await screen.findByTestId("custom-err");
		expect(errNode).toHaveTextContent("Failed to fetch");

		vi.unstubAllGlobals();
	});

	it("renders parsed email metadata and HTML body when available", async () => {
		const mockBuffer = new ArrayBuffer(8);
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			arrayBuffer: () => Promise.resolve(mockBuffer),
		});
		vi.stubGlobal("fetch", mockFetch);

		mockParseOutlookMsg.mockReturnValue({
			subject: "Critical Heater Trip",
			from: "Operator <operator@field.test>",
			to: "Engineer <engineer@office.test>",
			cc: "—",
			sentAt: "2026-07-21 10:00:00 UTC",
			attachmentNames: ["screenshot.png", "logs.txt"],
			bodyHtml:
				"<p>The heater has tripped with error code <strong>E-402</strong>.</p>",
			bodyText: "The heater has tripped with error code E-402.",
		});

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);

		// Check metadata fields
		expect(await screen.findByText("Critical Heater Trip")).toBeInTheDocument();
		expect(
			screen.getByText("Operator <operator@field.test>")
		).toBeInTheDocument();
		expect(
			screen.getByText("Engineer <engineer@office.test>")
		).toBeInTheDocument();
		expect(screen.queryByText("Cc")).not.toBeInTheDocument(); // CC is '—' so Cc row is not rendered
		expect(screen.getByText("2026-07-21 10:00:00 UTC")).toBeInTheDocument();
		expect(screen.getByText("screenshot.png, logs.txt")).toBeInTheDocument();

		// Check html body render and sanitization
		const htmlBodyNode = screen.getByText("E-402");
		expect(htmlBodyNode.tagName).toBe("STRONG");

		vi.unstubAllGlobals();
	});

	it("renders CC row when Cc is present", async () => {
		const mockBuffer = new ArrayBuffer(8);
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			arrayBuffer: () => Promise.resolve(mockBuffer),
		});
		vi.stubGlobal("fetch", mockFetch);

		mockParseOutlookMsg.mockReturnValue({
			subject: "Critical Heater Trip",
			from: "Operator <operator@field.test>",
			to: "Engineer <engineer@office.test>",
			cc: "Manager <manager@office.test>",
			sentAt: "2026-07-21 10:00:00 UTC",
			attachmentNames: [],
			bodyHtml: "",
			bodyText: "The heater has tripped.",
		});

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);

		expect(await screen.findByText("Cc")).toBeInTheDocument();
		expect(
			screen.getByText("Manager <manager@office.test>")
		).toBeInTheDocument();

		// Check text fallback body
		expect(screen.getByText("The heater has tripped.")).toBeInTheDocument();

		vi.unstubAllGlobals();
	});

	it("renders empty body placeholder when both html and text bodies are missing", async () => {
		const mockBuffer = new ArrayBuffer(8);
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			arrayBuffer: () => Promise.resolve(mockBuffer),
		});
		vi.stubGlobal("fetch", mockFetch);

		mockParseOutlookMsg.mockReturnValue({
			subject: "Subject",
			from: "From",
			to: "To",
			cc: "—",
			sentAt: "Sent",
			attachmentNames: [],
			bodyHtml: "",
			bodyText: "",
		});

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);

		expect(await screen.findByText("No message body.")).toBeInTheDocument();

		vi.unstubAllGlobals();
	});

	it("renders empty body container when DOMPurify.sanitize returns null", async () => {
		const mockBuffer = new ArrayBuffer(8);
		const mockFetch = vi.fn().mockResolvedValue({
			ok: true,
			arrayBuffer: () => Promise.resolve(mockBuffer),
		});
		vi.stubGlobal("fetch", mockFetch);

		// Spy on DOMPurify.sanitize because it is imported directly by OutlookMessageRenderer
		// and we need to simulate the DocumentFragment | null return path (e.g. unparseable input).
		const sanitizeSpy = vi
			.spyOn(DOMPurify, "sanitize")
			.mockReturnValue(null as never);

		mockParseOutlookMsg.mockReturnValue({
			subject: "Malformed Email",
			from: "Operator <operator@field.test>",
			to: "Engineer <engineer@office.test>",
			cc: "—",
			sentAt: "2026-07-21 10:00:00 UTC",
			attachmentNames: [],
			bodyHtml: "<p>Malformed</p>",
			bodyText: "",
		});

		render(<OutlookMessageRenderer url="https://cdf.test/email.msg" />);

		expect(await screen.findByText("Malformed Email")).toBeInTheDocument();
		expect(screen.queryByText("null")).not.toBeInTheDocument();

		sanitizeSpy.mockRestore();
		vi.unstubAllGlobals();
	});

	it("strips style and target attributes, adds rel=noopener noreferrer to links, and blocks remote images", async () => {
		mockParseOutlookMsg.mockReturnValue({
			subject: "s",
			from: "a",
			to: "b",
			cc: "-",
			sentAt: "2026-07-21",
			attachmentNames: [],
			bodyHtml:
				'<p>lead</p><a href="https://e.example" target="_blank" style="position:fixed">x</a><div style="background:url(https://t.example/p.png)">y</div><img src="https://t.example/pixel.png" alt="tracker" />',
			bodyText: "",
		});
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: true,
				arrayBuffer: async () => new ArrayBuffer(1),
			})
		);

		const { container } = render(
			<OutlookMessageRenderer url="https://cdf.test/e.msg" />
		);
		expect(await screen.findByText("x")).toBeInTheDocument();

		const anchor = container.querySelector("a");
		expect(anchor?.getAttribute("rel")).toBe("noopener noreferrer");
		expect(anchor?.getAttribute("target")).toBeNull();
		expect(container.querySelector("img")).toBeNull();
		expect(container.innerHTML).not.toMatch(/position:\s*fixed/);
		expect(container.innerHTML).not.toMatch(/t\.example/);

		vi.unstubAllGlobals();
	});
});
