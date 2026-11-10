import { describe, expect, it } from "vitest";
import { reformatJson } from "./datasetJsonText";

// A cell as log curation stores it: the captured {{input}} is written {{input}}.
const captured = '[{"name":"search","arguments":{"q":"{\\u007binput}}","n":1}}]';

describe("reformatJson", () => {
	it("keeps a captured literal {{input}} escaped after an edit to another argument", () => {
		const edited = JSON.parse(JSON.stringify(JSON.parse(captured))); // sanity: plain round trip decodes it
		expect(edited[0].arguments.q).toBe("{{input}}");
		const editedText = reformatJson(captured, 2).replace('"n": 1', '"n": 2');
		expect(editedText).toContain("{\\u007binput}}");
		expect(editedText).not.toContain("{{");
		expect(reformatJson(editedText, 2)).toBe(editedText);
	});

	it("leaves a placeholder the user typed as a placeholder", () => {
		const typed = '{"q":"{{input}}"}';
		expect(reformatJson(typed, 2)).toBe('{\n  "q": "{{input}}"\n}');
	});

	it("keeps both kinds apart in one cell", () => {
		const out = reformatJson('{"a":"{\\u007bx}}","b":"{{y}}"}');
		expect(out).toBe('{"a":"{\\u007bx}}","b":"{{y}}"}');
	});

	it("does not touch an escaped backslash followed by u007b", () => {
		const text = '{"a":"\\\\u007b"}';
		expect(reformatJson(text)).toBe(text);
	});

	it("returns text that is not JSON as it is", () => {
		expect(reformatJson("{\\u007b not json")).toBe("{\\u007b not json");
	});
});