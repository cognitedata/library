import { describe, expect, it } from "vitest";
import { defined } from "@/test/defined";
import { getEquipmentProfile } from "./iso14224Reference";

describe(getEquipmentProfile.name, () => {
	it.each([null, undefined, "", "unknownEquipmentXYZ"])(
		"returns null for %p",
		(input) => {
			expect(getEquipmentProfile(input)).toBeNull();
		}
	);

	it.each([
		["pump", undefined],
		["PUMP", undefined],
		["centrifugal pump", undefined],
		["compressor", undefined],
		["turbine", undefined],
		["STABILIZER OVERHEAD CONDENSER", "Heat Exchanger"],
	])("matches %s to a profile", (input, expectedLabel) => {
		const profile = getEquipmentProfile(input);
		expect(profile).not.toBeNull();
		expect(profile?.classLabel).toBeTruthy();
		if (expectedLabel) {
			expect(profile?.classLabel).toBe(expectedLabel);
		}
	});

	it("returns a profile with valid failureModes and failureMechanisms shapes", () => {
		const profile = defined(getEquipmentProfile("pump"));

		expect(profile).toMatchObject({
			classLabel: expect.any(String),
			failureModes: expect.any(Array),
			failureMechanisms: expect.any(Array),
		});
		expect(profile.failureModes.length).toBeGreaterThan(0);

		for (const mode of profile.failureModes) {
			expect(mode).toMatchObject({
				code: expect.any(String),
				name: expect.any(String),
				description: expect.any(String),
				frequencyRange: expect.any(Array),
			});
		}
	});

	it("matches whole words and resolves 'Compressor aftercooler' to Compressor (F07)", () => {
		expect(
			getEquipmentProfile("Compressor aftercooler")?.classLabel.toLowerCase()
		).toContain("compressor");
	});

	it("returns null for short two-letter codes and single characters (F07)", () => {
		expect(getEquipmentProfile("PU")).toBeNull();
		expect(getEquipmentProfile("e")).toBeNull();
	});
});
