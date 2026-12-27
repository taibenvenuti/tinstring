"""Generate a fresh owner-run loopback relay and two dedicated MCP mailboxes.

No network, existing config, runtime credentials or relay database is accessed.
This is intentionally POSIX-only; Windows owners use the manual ACL workflow.
"""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import stat
import sys
import uuid

ROOT = Path(__file__).resolve().parents[2]
HANDLE = re.compile(r"[a-z0-9][a-z0-9_-]*(/[a-z0-9][a-z0-9_-]*){2}")


def bounded_int(low, high):
    def convert(value):
        try:
            n = int(value)
        except ValueError:
            raise argparse.ArgumentTypeError("expected an integer") from None
        if not low <= n <= high:
            raise argparse.ArgumentTypeError(f"expected {low} through {high}")
        return n
    return convert


def verify_private(fd, mode, kind):
    info = os.fstat(fd)
    if (info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode
            or not kind(info.st_mode)):
        raise ValueError("could not establish required private ownership and mode")


def private_json(directory_fd, name, data):
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600, dir_fd=directory_fd)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        verify_private(file.fileno(), 0o600, stat.S_ISREG)
        json.dump(data, file, indent=2)
        file.write("\n")


def new_directory(parent_fd, name):
    os.mkdir(name, 0o700, dir_fd=parent_fd)
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                 dir_fd=parent_fd)
    try:
        verify_private(fd, 0o700, stat.S_ISDIR)
    except BaseException:
        os.close(fd)
        raise
    return fd


def bootstrap(args):
    if os.name != "posix":
        raise ValueError("POSIX private-directory setup only; use the manual Windows ACL guide")
    handles = (args.a, args.b)
    if handles[0] == handles[1] or any(len(h) > 128 or not HANDLE.fullmatch(h) for h in handles):
        raise ValueError("provide two different three-segment lowercase handles")
    root = Path(args.directory).expanduser()
    if not root.is_absolute() or root.name in ("", ".", ".."):
        raise ValueError("use an absolute fresh directory path")
    if any(ord(c) < 32 or ord(c) == 127 for c in str(root)):
        raise ValueError("directory path contains control characters")
    # Refuse noncanonical paths and worktrees. Never put tokens in a checkout.
    parent = root.parent
    if parent.resolve(strict=True) != parent:
        raise ValueError("parent directory must be canonical, without symlink components")
    if (parent == ROOT or ROOT in parent.parents or any(
            (p / ".git").is_file() or (p / ".git" / "HEAD").is_file()
            for p in (parent, *parent.parents))):
        raise ValueError("choose a directory outside Git worktrees")
    # Do not place the owner-only directory below an untrusted, renameable
    # ancestor. A sticky system temp directory is safe for an owned child.
    for ancestor in parent.parents:
        info = ancestor.stat()
        if info.st_uid not in (0, os.getuid()) or (
                info.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
                and not info.st_mode & stat.S_ISVTX):
            raise ValueError("untrusted writable ancestor")
    parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(parent_fd)
        if info.st_uid != os.getuid() or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
            raise ValueError("parent must be owned by you and not group/world writable")
        tokens = [secrets.token_urlsafe(32) for _ in handles]
        guids = [str(uuid.uuid4()) for _ in handles]
        operations = [(args.a_reply, args.a_start), (args.b_reply, args.b_start)]
        expires = (datetime.now(timezone.utc) + timedelta(hours=args.grant_hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
        entries, configs = {}, []
        for i, handle in enumerate(handles):
            j = 1-i
            reply, start = operations[i]
            grant = {"peer": handles[j], "peer_guid": guids[j], "reply": reply, "start": start}
            # Restrict the raw credential too, even when both operations are off.
            entries[handle] = {
                "token_sha256": hashlib.sha256(tokens[i].encode()).hexdigest(),
                "identity_type": "agent", "guid": guids[i],
                "mcp_outbound": {**grant, "sender_guid": guids[i], "expires_at": expires,
                                 "reply_daily": args.daily_limit, "start_daily": args.daily_limit},
            }
            mailbox = root / ("a" if i == 0 else "b")
            cfg = {"handle": handle, "token": tokens[i], "expected_guid": guids[i],
                   "relay_url": f"ws://127.0.0.1:{args.port}", "inbox_db": str(mailbox / "inbox.db")}
            if reply or start:
                cfg["outbound"] = grant
            configs.append(cfg)

        old_mask = os.umask(0o077)
        try:
            root_fd = new_directory(parent_fd, root.name)
            try:
                private_json(root_fd, "participants.json", entries)
                for name, cfg in zip(("a", "b"), configs):
                    child_fd = new_directory(root_fd, name)
                    try:
                        private_json(child_fd, "config.json", cfg)
                        private_json(child_fd, "mcp.json", {
                            "mcpServers": {"tinstring-local": {
                                "command": sys.executable,
                                "args": [str(ROOT / "adapter/local/server.py")],
                                "env": {"TINSTRING_LOCAL_CONFIG": str(root / name / "config.json")},
                            }},
                        })
                    finally:
                        os.close(child_fd)
            finally:
                os.close(root_fd)
        finally:
            os.umask(old_mask)
    finally:
        os.close(parent_fd)
    # Copyable command has paths only; clean environment excludes all legacy
    # and current monitor/identity/relay settings, including request-time ones.
    command = ["env", "-i", "TINSTRING_HOST=127.0.0.1", f"TINSTRING_PORT={args.port}",
               f"TINSTRING_DB={root / 'relay.db'}", f"TINSTRING_PARTICIPANTS={root / 'participants.json'}",
               sys.executable, str(ROOT / "relay/relay.py")]
    print(f"Created new private state: {root}")
    print(f"Relay (run separately): (umask 077; {shlex.join(command)})")
    print(f"Host A configuration: {root / 'a/mcp.json'}")
    print(f"Host B configuration: {root / 'b/mcp.json'}")
    for i, label in enumerate(("A", "B")):
        j = 1 - i
        reply, start = operations[i]
        print(f"{label}: {handles[i]} (GUID {guids[i]}) -> {handles[j]} (GUID {guids[j]}); "
              f"reply={str(reply).lower()}, start={str(start).lower()}")
    if any(reply or start for reply, start in operations):
        print(f"Grant expiry: {expires}; each operation capped at {args.daily_limit} per UTC day.")
    else:
        print("Outbound disabled for both identities at the relay and local MCP.")
    print("Both identities belong to the same OS owner. Keep this whole directory private.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", help="absolute fresh private state directory, outside Git")
    parser.add_argument("--a", required=True, help="first participant handle")
    parser.add_argument("--b", required=True, help="second participant handle")
    parser.add_argument("--port", type=bounded_int(1024, 65535), default=8765)
    parser.add_argument("--grant-hours", type=bounded_int(1, 24*30), help="explicit expiry in hours when enabling sends")
    parser.add_argument("--daily-limit", type=bounded_int(1, 1000), help="explicit per-operation UTC-day cap when enabling sends")
    for name in ("a-reply", "a-start", "b-reply", "b-start"):
        parser.add_argument("--" + name, action="store_true")
    args = parser.parse_args()
    if any((args.a_reply, args.a_start, args.b_reply, args.b_start)):
        if args.grant_hours is None or args.daily_limit is None:
            parser.error("outbound flags require explicit --grant-hours and --daily-limit")
    # Both false still need a valid relay enrollment shape. Values never
    # authorize sends; only explicit owner-selected operation flags do.
    args.grant_hours = args.grant_hours or 1
    args.daily_limit = args.daily_limit or 1
    try:
        bootstrap(args)
    except FileExistsError:
        parser.exit(1, "Refused existing path; nothing is overwritten. Choose a new directory.\n")
    except (OSError, ValueError):
        # Do not expose paths or token-containing exception detail.
        parser.exit(1, "Setup refused or incomplete; check POSIX, absolute path, parent ownership and handles. No existing files are overwritten. Inspect any newly created private directory before retrying with a new path.\n")


if __name__ == "__main__":
    main()
