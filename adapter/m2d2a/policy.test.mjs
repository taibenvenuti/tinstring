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
    fixture: "dot_mcp_oauth", revision: "test-v2", read_only: true,
    relay_connected: true, participant: "owner/dot", participant_enrolled: true,
    relay_error: null,
  });
  assert.deepEqual(checkResult("test-v2", null), {
    fixture: "dot_mcp_oauth", revision: "test-v2", read_only: true,
    relay_connected: false, participant: null, participant_enrolled: false,
    relay_error: "binding_error",
  });
  assert.deepEqual(
    checkResult("test-v2", { ok: false, error: { code: "not_enrolled" } }), {
      fixture: "dot_mcp_oauth", revision: "test-v2", read_only: true,
      relay_connected: false, participant: null, participant_enrolled: false,
      relay_error: "not_enrolled",
    });
  assert.throws(() => checkResult("arbitrary text"), /fixture revision/);
});
