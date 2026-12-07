import { describe, expect, it, vi } from "vitest";
import { createMockCogniteClient } from "./createMockCogniteClient";

describe("createMockCogniteClient", () => {
	it("returns default project and request metadata", async () => {
		const client = createMockCogniteClient();
		expect(client.project).toBe("test-project");
		expect(client.getBaseUrl()).toBe("https://api.cognitedata.com");
		expect(await client.authenticate()).toBe("test-token");
		expect(client.getDefaultRequestHeaders()).toEqual({
			Authorization: "Bearer test-token",
		});
	});

	it("accepts typed instances and profiles overrides without casts", () => {
		const retrieve = vi.fn();
		const list = vi.fn();
		const search = vi.fn();
		const query = vi.fn();
		const upsert = vi.fn();
		const del = vi.fn();
		const me = vi.fn();

		const client = createMockCogniteClient({
			instances: {
				retrieve,
				list,
				search,
				query,
				upsert,
				delete: del,
			},
			profiles: {
				me,
			},
		});

		expect(client.instances.retrieve).toBe(retrieve);
		expect(client.instances.list).toBe(list);
		expect(client.instances.search).toBe(search);
		expect(client.instances.query).toBe(query);
		expect(client.instances.upsert).toBe(upsert);
		expect(client.instances.delete).toBe(del);
		expect(client.profiles.me).toBe(me);
	});
});
