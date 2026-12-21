import assert from "node:assert/strict";
import { test } from "node:test";
import { ownerAllowed, checkResult } from "./policy.mjs";

test("identity mapping defaults to deny", () => {
  assert.equal(ownerAllowed("", { ownerSubject: "" }), false);
  assert.equal(ownerAllowed("owner-fixture", {}), false);
  assert.equal(ownerAllowed("owner-fixture", { ownerSubject: "other-fixture" }), false);
  assert.equal(ownerAllowed("owner-fixture", { ownerSubject: "owner-fixture" }), true);
});
test("check result reports relay ping truthfully", () => {
  assert.deepEqual(checkResult("test-v2", { ok: true, participant: "owner/dot" }), {
    fixture: "tinstring_mcp_oauth", revision: "test-v2", read_only: true,
    relay_connected: true, participant: "owner/dot",
    participant_display_name: null, participant_label: "owner/dot",
    participant_guid: null, participant_identity_type: null,
    participant_enrolled: true, relay_error: null,
  });
  assert.deepEqual(checkResult("test-v2", null), {
    fixture: "tinstring_mcp_oauth", revision: "test-v2", read_only: true,
    relay_connected: false, participant: null,
    participant_display_name: null, participant_label: null,
    participant_guid: null, participant_identity_type: null,
    participant_enrolled: false, relay_error: "binding_error",
  });
  assert.deepEqual(
    checkResult("test-v2", { ok: false, error: { code: "not_enrolled" } }), {
      fixture: "tinstring_mcp_oauth", revision: "test-v2", read_only: true,
      relay_connected: false, participant: null,
      participant_display_name: null, participant_label: null,
      participant_guid: null, participant_identity_type: null,
      participant_enrolled: false, relay_error: "not_enrolled",
    });
  assert.throws(() => checkResult("arbitrary text"), /fixture revision/);
});

test("check result carries identity surfaces from ping", () => {
  const relay = { ok: true, participant: "tai/dot/1", guid: "guid-dot",
                  display_name: "Törla", identity_type: "agent",
                  enrolled: true };
  const r = checkResult("test-v2", relay);
  assert.equal(r.participant_display_name, "Törla");
  assert.equal(r.participant_label, "Törla (tai/dot/1)");
  assert.equal(r.participant_guid, "guid-dot");
  assert.equal(r.participant_identity_type, "agent");
  assert.equal(r.participant_enrolled, true);
  assert.equal(r.relay_error, null);
  // enrolled:false from the relay is reported, not papered over.
  assert.equal(checkResult("test-v2", { ...relay, enrolled: false })
    .participant_enrolled, false);
});

test("check result enforces the participant guid pin", () => {
  const relay = { ok: true, participant: "tai/dot/1", guid: "guid-dot",
                  display_name: "Törla", enrolled: true };
  const match = checkResult("test-v2", relay,
    { participantGuidPin: "guid-dot" });
  assert.equal(match.participant_enrolled, true);
  assert.equal(match.relay_error, null);
  for (const r of [checkResult("test-v2", relay,
                      { participantGuidPin: "guid-other" }),
                    checkResult("test-v2", { ...relay, guid: undefined },
                      { participantGuidPin: "guid-dot" })]) {
    // Relay answered, but identity does not satisfy the pin.
    assert.equal(r.relay_connected, true);
    assert.equal(r.participant_enrolled, false);
    assert.equal(r.relay_error, "guid_mismatch");
  }
});
