// Participant identity surfaces: handles, display names, GUID pins.
//
// Identity model (see SPEC / adapter README):
//   handle        `<user>/<type>/<instance>` (e.g. tai/muse/1,
//                 tai/dot/1); two-segment legacy handles still parse.
//                 Handles are the stable address used in logs, scoped
//                 message keys and grants.
//   display name  mutable Unicode label (e.g. "Lödra", "Törla").
//                 Chat surfaces ALWAYS show the display name; the
//                 handle is secondary, for disambiguation. A display
//                 name is NOT trusted identity: anyone may pick the
//                 same one, and it can change at any time. Never
//                 grant permissions or attribute authority based on
//                 a display name — that is what handles (and, when
//                 pinned, GUIDs) are for.
//   guid          relay-assigned stable participant ID. Owners may
//                 pin it in the grant (GRANT_PARTICIPANT_GUID /
//                 GRANT_COUNTERPARTY_GUID) so a handle re-enrolled
//                 to a different agent fails closed.

const SEGMENT_RE = /^[a-z0-9][a-z0-9-_]*$/;

// 2-3 segments, each [a-z0-9][a-z0-9-_]*.
export function isValidHandle(handle) {
  if (typeof handle !== "string") return false;
  const parts = handle.split("/");
  return (parts.length === 2 || parts.length === 3) &&
    parts.every((p) => SEGMENT_RE.test(p));
}

// Display names are descriptive metadata from the relay. Collapse
// whitespace/control characters and cap length before putting one in
// a label, so a name cannot forge extra log/chat lines.
export function cleanDisplayName(name) {
  if (typeof name !== "string") return null;
  const cleaned = [...name]
    .map((ch) => (ch.codePointAt(0) < 0x20 || ch.codePointAt(0) === 0x7f
      ? " " : ch))
    .join("")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, 64)
    .trim();
  return cleaned || null;
}

// Chat-surface label: display name primary, handle secondary —
// "Törla (tai/dot/1)". The handle is always present when a display
// name is, which is what disambiguates two participants who share a
// display name. Without a display name, the handle alone.
export function displayLabel(displayName, handle) {
  const name = cleanDisplayName(displayName);
  if (!name || name === handle) return handle ?? null;
  return handle ? `${name} (${handle})` : name;
}

// Parse an optional GUID pin env var. Unset/blank means no pin
// ({pin: null}); a set-but-malformed pin is an error so config
// fails closed instead of silently dropping the pin.
export function parseGuidPin(value, envName) {
  if (value === undefined || value === null ||
      (typeof value === "string" && value.trim() === "")) {
    return { pin: null };
  }
  if (typeof value !== "string" || value.trim() !== value ||
      value.length > 128 || /\s/.test(value)) {
    return { error: `${envName} is not a valid GUID pin` };
  }
  return { pin: value };
}

// Check a relay-reported GUID against an optional pin. No pin means
// no check. With a pin, a missing or different GUID denies with the
// stable code guid_mismatch (fail closed: a relay that does not
// report GUIDs yet cannot satisfy a pin).
export function checkGuidPin(pinned, actual, who = "participant") {
  if (!pinned) return { allow: true };
  if (typeof actual === "string" && actual === pinned) {
    return { allow: true };
  }
  return {
    allow: false,
    code: "guid_mismatch",
    detail: `${who} GUID reported by the relay does not match the ` +
      "pinned GUID in the grant; refusing (the handle may have " +
      "been re-enrolled to a different agent, or the relay does " +
      "not report GUIDs)",
  };
}
