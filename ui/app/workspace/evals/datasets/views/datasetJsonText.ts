// A private-use character standing in for the escape { while text is round-tripped
// through JSON.parse. It is never part of the text the editor shows.
const BRACE_ESCAPE_MARK = "";

// reformatJson rewrites JSON text with the given indent and keeps every { escape in a
// string as it was. Curating a log stores a literal {{ as {{ so Tool Call Accuracy does
// not read it as a placeholder, and JSON.parse would decode that back into a live {{. A {{
// the user typed is not an escape and stays a placeholder. Text that is not JSON comes back
// as it is.
export function reformatJson(text: string, indent?: number): string {
	// A text that already holds the mark cannot be told apart from an escape, so it is not protected.
	const protect = !text.includes(BRACE_ESCAPE_MARK);
	// An escaped backslash comes first so that \\u007b, the text backslash-u007b, is left alone.
	const marked = protect ? text.replace(/(\\\\)|\\u007b/gi, (match, backslashes) => (backslashes ? match : BRACE_ESCAPE_MARK)) : text;
	try {
		const out = JSON.stringify(JSON.parse(marked), null, indent);
		return protect ? out.split(BRACE_ESCAPE_MARK).join("\\u007b") : out;
	} catch {
		return text;
	}
}