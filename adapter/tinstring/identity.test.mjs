import assert from "node:assert/strict";
import { test } from "node:test";
import { isValidHandle, cleanDisplayName, displayLabel,
         parseGuidPin, checkGuidPin } from "./identity.mjs";

test("handles: 2-3 segments of [a-z0-9][a-z0-9-_]*", () => {
  for (const ok of ["tai/muse/1", "tai/dot/1", "owner/dot",
                    "alex/pepper", "a1/b-2/c_3"]) {
    assert.equal(isValidHandle(ok), true, ok);
  }
  for (const bad of ["tai", "tai/muse/1/extra", "Tai/muse/1",
                     "tai//1", "/tai/muse", "tai/muse/", "-tai/muse",
                     "tai/muse/1 ", "tai/mu se/1", "", null, 42]) {
    assert.equal(isValidHandle(bad), false, String(bad));
  }
});

test("display label: name primary, handle secondary", () => {
  assert.equal(displayLabel("Törla", "tai/dot/1"), "Törla (tai/dot/1)");
  assert.equal(displayLabel("Lödra", "tai/muse/1"), "Lödra (tai/muse/1)");
  // No display name (or name == handle): handle alone.
  assert.equal(displayLabel(null, "tai/dot/1"), "tai/dot/1");
  assert.equal(displayLabel("", "tai/dot/1"), "tai/dot/1");
  assert.equal(displayLabel("tai/dot/1", "tai/dot/1"), "tai/dot/1");
  // Same display name, different handles: labels stay distinct.
  assert.notEqual(displayLabel("Törla", "tai/dot/1"),
                  displayLabel("Törla", "alex/dot/1"));
});

test("display names are cleaned before labelling", () => {
  assert.equal(cleanDisplayName("  Törla\n(fake)  "), "Törla (fake)");
  assert.equal(cleanDisplayName("\n\t"), null);
  assert.equal(cleanDisplayName(42), null);
  assert.equal(cleanDisplayName("x".repeat(100)).length, 64);
});

test("guid pin parsing: unset is no pin, malformed is an error", () => {
  assert.deepEqual(parseGuidPin(undefined, "GRANT_PARTICIPANT_GUID"),
    { pin: null });
  assert.deepEqual(parseGuidPin("", "GRANT_PARTICIPANT_GUID"),
    { pin: null });
  assert.deepEqual(parseGuidPin("  ", "GRANT_PARTICIPANT_GUID"),
    { pin: null });
  assert.deepEqual(
    parseGuidPin("11111111-2222-3333-4444-555555555555",
                 "GRANT_PARTICIPANT_GUID"),
    { pin: "11111111-2222-3333-4444-555555555555" });
  for (const bad of ["has space", " padded", "x".repeat(129), 42]) {
    assert.match(parseGuidPin(bad, "GRANT_PARTICIPANT_GUID").error,
      /GRANT_PARTICIPANT_GUID/);
  }
});

test("guid pin check: unset allows, match allows, else guid_mismatch", () => {
  assert.deepEqual(checkGuidPin(null, "anything"), { allow: true });
  assert.deepEqual(checkGuidPin(null, null), { allow: true });
  assert.deepEqual(checkGuidPin("guid-1", "guid-1"), { allow: true });
  for (const actual of ["guid-2", null, undefined, "", 42]) {
    const r = checkGuidPin("guid-1", actual, "counterparty");
    assert.equal(r.allow, false);
    assert.equal(r.code, "guid_mismatch");
    assert.match(r.detail, /counterparty/);
  }
});
