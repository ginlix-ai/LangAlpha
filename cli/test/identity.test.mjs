import { expect, it } from "vitest";
import { validateIdentity } from "../scripts/identity.mjs";

const other = {
  command: "quillbox", displayName: "Quill Box", packageName: "@example/quillbox",
  namespace: "quillbox", defaultServer: "https://example.test",
};

it("defaults to no aliases and keeps a scoped package distinct from its command", () => {
  expect(validateIdentity(other)).toEqual({ ...other, aliases: [] });
});

it.each([
  { aliases: ["la"] }, { command: "langalpha" }, { namespace: "langalpha" }, { packageName: "langalpha" },
  { aliases: ["quillbox"] }, { aliases: ["agent-browser"] }, { aliases: ["a", "a"] }, { aliases: [""] },
  { command: "../bin" }, { command: "box;exit" }, { namespace: "../langalpha" }, { displayName: "box\n" }, { displayName: "a\u2028b" },
  { defaultServer: "https://example.test/?bad" }, { defaultServer: "https://user:password@example.test" },
])("refuses unsafe or overlapping identities %j", (change) => {
  expect(() => validateIdentity({ ...other, ...change })).toThrow();
});
