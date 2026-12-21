import { checkGuidPin, cleanDisplayName, displayLabel }
  from "./identity.mjs";

export const READ_SCOPE = "tinstring:read";

export function ownerAllowed(ownerSubject, props) {
  return typeof ownerSubject === "string" && ownerSubject.length > 0 &&
    typeof props?.ownerSubject === "string" && props.ownerSubject === ownerSubject;
}

// Connection check result. relay_connected reflects a live ping of the
// relay adapter entrypoint for the configured participant; read_only
// describes this check tool itself, not the whole connection.
//
// Identity: participant is the handle (logs/IDs/grants);
// participant_display_name is the mutable chat-surface name and
// participant_label the ready-to-show "Name (handle)" form. The
// display name is not trusted identity. participant_guid is the
// relay-reported stable ID; when the owner pinned it
// (GRANT_PARTICIPANT_GUID, passed in as participantGuidPin) a
// mismatch — or a relay that reports no GUID — reports
// relay_error "guid_mismatch" and participant_enrolled false, even
// though the relay itself answered.
export function checkResult(revision, relay, { participantGuidPin = null } = {}) {
  if (typeof revision !== "string" || !/^[a-zA-Z0-9._-]{1,48}$/.test(revision)) {
    throw new Error("Missing or invalid fixture revision");
  }
  const ok = relay?.ok === true;
  const guid = ok
    ? checkGuidPin(participantGuidPin, relay.guid, "participant")
    : { allow: true };
  const displayName = ok ? cleanDisplayName(relay.display_name) : null;
  return {
    fixture: "tinstring_mcp_oauth",
    revision,
    read_only: true,
    relay_connected: ok,
    participant: relay?.participant ?? null,
    participant_display_name: displayName,
    participant_label: ok
      ? displayLabel(displayName, relay.participant ?? null) : null,
    participant_guid: ok ? (relay.guid ?? null) : null,
    participant_identity_type: ok ? (relay.identity_type ?? null) : null,
    participant_enrolled: ok && relay.enrolled !== false && guid.allow,
    // Distinguishes a thrown ping (binding/entrypoint/RPC failure) from
    // a relay that answered but does not enrol the participant, and
    // from an enrolled participant whose GUID fails the owner's pin.
    relay_error: !ok ? (relay?.error?.code ?? "binding_error")
      : (!guid.allow ? guid.code : null),
  };
}
