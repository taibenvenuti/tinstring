// Run from any directory after editing the portable skill. The hosted
// deployment helper uploads one JS bundle; embed the text in that bundle.
import { readFile, writeFile } from "node:fs/promises";

const skill = await readFile(new URL("../../../skill/twolt/SKILL.md", import.meta.url), "utf8");
const boundary = skill.indexOf("\n---\n");
const body = skill.slice(boundary + 5).trim();
if (!skill.startsWith("---\n") || boundary < 0 || !body) throw new Error("invalid TWOLT skill");
await writeFile(new URL("../twolt.mjs", import.meta.url),
  "// Generated from skill/twolt/SKILL.md (body only). Keep the parity test green.\n" +
  `export const TWOLT_INSTRUCTIONS = ${JSON.stringify(body)};\n`);
