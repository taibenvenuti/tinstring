import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { TWOLT_INSTRUCTIONS } from "./twolt.mjs";

test("the hosted instruction text is exactly the portable skill body", async () => {
  const skill = await readFile(new URL("../../skill/twolt/SKILL.md", import.meta.url), "utf8");
  assert.match(skill, /^---\nname: twolt\n/);
  const boundary = skill.indexOf("\n---\n");
  assert.ok(boundary > 0);
  assert.equal(TWOLT_INSTRUCTIONS, skill.slice(boundary + 5).trim());
  assert.match(TWOLT_INSTRUCTIONS, /^## TWOLT — The Way of Least Tokens\n/);
});
