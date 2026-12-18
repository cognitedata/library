import { describe, expect, it, vi } from "vitest";

import { parseOutlookMsg } from "./parseOutlookMsg";

const reader = vi.hoisted(() => ({ data: {} as Record<string, unknown> }));

// Third-party binary MSG parser boundary mocked for deterministic unit tests
vi.mock("@kenjiuno/msgreader-web-ng", () => ({
	MsgReader: class {
		getFileData() {
			return reader.data;
		}
	},
}));

function parse(data: Record<string, unknown>) {
	reader.data = data;
	return parseOutlookMsg(new ArrayBuffer(8));
}

describe(parseOutlookMsg.name, () => {
	it("maps a complete message", () => {
		const result = parse({
			subject: "Heater trip",
			senderName: "Operator",
			senderSmtpAddress: "operator@field.test",
			recipients: [
				{
					recipType: "to",
					name: "Engineer",
					smtpAddress: "engineer@office.test",
				},
				{ recipType: "to", name: "Lead", email: "lead@office.test" },
				{ recipType: "cc", name: "Safety", smtpAddress: "safety@office.test" },
				{ recipType: "bcc", name: "Hidden", smtpAddress: "hidden@office.test" },
			],
			messageDeliveryTime: "2026-07-21 10:00:00 UTC",
			bodyHtml: "<p>Hi</p>",
			body: "Hi",
			attachments: [{ fileName: "log.txt" }, { name: "photo.png" }, {}],
		});

		expect(result).toEqual({
			subject: "Heater trip",
			from: "Operator <operator@field.test>",
			to: "Engineer <engineer@office.test>, Lead <lead@office.test>",
			cc: "Safety <safety@office.test>",
			sentAt: "2026-07-21 10:00:00 UTC",
			bodyHtml: "<p>Hi</p>",
			bodyText: "Hi",
			attachmentNames: ["log.txt", "photo.png"],
		});
	});

	it("throws the reader error", () => {
		expect(() => parse({ error: "Not a valid MSG file" })).toThrow(
			"Not a valid MSG file"
		);
	});

	it("uses placeholders when the message has no data", () => {
		expect(parse({})).toEqual({
			subject: "(No subject)",
			from: "—",
			to: "—",
			cc: "—",
			sentAt: "—",
			bodyHtml: null,
			bodyText: "",
			attachmentNames: [],
		});
	});

	it("formats people with only a name, only an address, or the same name and address", () => {
		expect(parse({ senderName: "Operator" }).from).toBe("Operator");
		expect(parse({ senderEmail: "op@field.test" }).from).toBe("op@field.test");
		expect(
			parse({ senderName: "op@field.test", senderEmail: "op@field.test" }).from
		).toBe("op@field.test");
	});

	it("falls back through the timestamp fields", () => {
		expect(parse({ clientSubmitTime: "submit" }).sentAt).toBe("submit");
		expect(parse({ creationTime: "created" }).sentAt).toBe("created");
	});

	it("decodes html bytes and falls back to the preview text", () => {
		const html = new TextEncoder().encode("<b>bytes</b>");

		const result = parse({ html, preview: "preview text" });

		expect(result.bodyHtml).toBe("<b>bytes</b>");
		expect(result.bodyText).toBe("preview text");
	});

	it("drops recipients without a name or address and keeps an empty list as a placeholder", () => {
		const result = parse({
			recipients: [{ recipType: "to" }, { recipType: "to", name: "Engineer" }],
		});

		expect(result.to).toBe("Engineer");
		expect(result.cc).toBe("—");
	});
});
