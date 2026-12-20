export const READ_SCOPE = "m2m:read";

export function ownerAllowed(ownerSubject, props) {
  return typeof ownerSubject === "string" && ownerSubject.length > 0 &&
    typeof props?.ownerSubject === "string" && props.ownerSubject === ownerSubject;
}

// Connection check result. relay_connected reflects a live ping of the
// relay adapter entrypoint for the configured participant; read_only
// describes this check tool itself, not the whole connection.
export function checkResult(revision, relay) {
  if (typeof revision !== "string" || !/^[a-zA-Z0-9._-]{1,48}$/.test(revision)) {
    throw new Error("Missing or invalid fixture revision");
  }
  return {
    fixture: "dot_mcp_oauth",
    revision,
    read_only: true,
    relay_connected: relay?.ok === true,
    participant: relay?.participant ?? null,
    participant_enrolled: relay?.ok === true,
    // Distinguishes a thrown ping (binding/entrypoint/RPC failure) from
    // a relay that answered but does not enrol the participant.
    relay_error: relay?.ok === true ? null
      : (relay?.error?.code ?? "binding_error"),
  };
}
