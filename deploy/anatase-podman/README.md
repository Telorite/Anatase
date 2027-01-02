# Anatase: rootless Podman (staging first)

This is an alternate package of the **same checked release binaries**, not a
second Cargo build or another database deployment. In GitHub Actions run the
existing release workflow with the reviewed ref, **package_oci=true** and
**deploy=false**. The build reuses the required exact-SHA CI checks and verified
release bundle; it uploads an OCI archive and provenance only. It never pushes
to a registry, logs into a server, creates a deployment tag, or switches a bot.

For an explicit compiled-native **build-only candidate**, additionally set
`native_candidate=true`. This requires the `rules-opt-in` CI lane; the workflow
refuses `deploy=true`. The OCI archive, image tag and provenance carry the
`native-candidate` profile (image `localhost/anatase-native-candidate:<commit>`),
separate from the ordinary PG artifact for the same source. This does **not**
qualify a native runtime owner, configure a live Turso database, or permit a
production rollout. The existing startup safeguards remain unchanged.

## GitOps without a new controller

1. Keep the approved source SHA, OCI manifest digest and image ID from
   `oci-provenance.json` in the infrastructure Git change. One reviewed
   `anatase@.container` template can serve multiple instance names. Put its
   immutable `Image=sha256:…` **image ID** in Git, not a mutable tag. Review and
   change that pin one rollout at a time; don't put credentials in Git.
2. On the chosen **staging** rootless user's machine, verify the artifacts
   came from that approved Actions run and check `sha256sum --strict -c SHA256SUMS`.
   Use `podman load -i anatase-<commit>.oci.tar`; confirm
   `podman image inspect --format '{{.Id}}' localhost/anatase:<commit>`
   equals the recorded image ID. Keep the last known-good image and pin.
3. Give each instance its own
   `~/.config/anatase/<instance>/instance.env` (mode 0600),
   `~/.config/anatase/<instance>/config/` (read-only inputs), and
   `~/.local/state/anatase/<instance>/` (writable files), all accessible to the
   rootless account. Set distinct expected PostgreSQL database and bot IDs.
   Use actual paths visible inside the container for configuration, helper
   binaries (`/usr/local/bin`), and persistent state. Configure a **reachable
   PostgreSQL address** for the selected Podman networking mode; container
   `127.0.0.1` is not the host. There is no host socket or inbound port in
   this private polling template.
4. Verify schema compatibility as a separate read-only operator step with
   `podman run --rm --env-file "$INSTANCE_ENV" --entrypoint /usr/local/bin/migrate "$IMAGE_ID" --check`
   on the same approved DB-access network as the bot. Have the expected DB pin
   set in that env file, and never omit `--check` for preflight. The image's normal entry point
   forces startup schema verification (no automatic migration). Do not run
   the native service and container against the same bot token concurrently:
   stop/verify the old consumer before a planned cutover. Install the pinned
   template in `~/.config/containers/systemd/anatase@.container`, run
   `systemctl --user daemon-reload` and explicitly start one
   `anatase@<instance>.service` when authorized. Check schema verification,
   polling, a known update and durable processing; then advance the next
   instance separately. Quadlet's process-ready state is not bot readiness.
5. For image-only rollback, revert the pin and repeat the one-consumer
   discipline. Do not assume compatibility after a separately applied
   schema migration or restore; follow the existing recovery procedure.

No automatic production reconciliation is provided. PostgreSQL remains the
writer and read authority. The ordinary CI release profile does not include
the experimental Turso boot gate or vector projections. The optional
host-based **Ask Python sandbox** is not supported by this container profile
(it needs dedicated host process/user setup); do not mount a host Podman
socket, add privileged mode, or silently turn it off in an existing
production profile. **YouTube subtitles** need a separately reviewed
`yt-dlp` runtime; it is not installed here. MCP helper binaries are bundled. Do not switch public MCP or the native
Ask-child setup based on the private staging check below.

## Private MCP sidecar staging only

Use the bundled `nedonews_mcp_http` from the same pinned OCI image. This is a
separate user unit, not a second poller or migrator. It runs the existing
RMCP read model with no Telegram, YouTube, or embedding provider configured.
The existing manifest and PostgreSQL scope validation still apply. The mode
also requires the exact unit/profile instance, expected database, and a real
restricted `nedobot_mcp_ro` login. It does not create roles, change grants or
provision scopes. `[public_mcp].enabled = true` in the staging profile opts into
the existing HTTP tool contract; the host exposure still comes from Podman.

1. Pre-create one dedicated rootless network per staging instance:
   `podman network create --internal anatase-mcp-<instance>`. Make its already
   provisioned staging PostgreSQL reachable on only that instance network.
   Do not use host networking or mount the Podman socket.
2. Place the instance profile and reviewed manifest in
   `~/.config/anatase/<instance>/mcp-config/`; use a separate mode-0600
   `~/.config/anatase/<instance>/mcp.env` with that database's restricted
   credentials. Do not copy the bot's token or writer/migration DSN.
3. Render the image ID in `anatase-mcp@.container.example`. Only if host
   access is needed, add the accompanying instance-specific Quadlet drop-in
   with a unique loopback port. The listener binds port 8787 inside the
   container; any peer intentionally attached to its network can reach it.
   Do not place a reverse proxy in front or expose a non-loopback host port.
   This mode is **not** per-user authentication; anyone on that host with
   loopback access can call the allowlisted tools.
4. On approved staging, inspect `systemctl --user cat anatase-mcp@<instance>`
   after daemon-reload. Start only that instance; check `podman port` reports
   only `127.0.0.1`, then initialize/list and run a scoped read. Stop it and
   verify the port disappears. For a profile, database, role, or manifest
   mismatch, startup must stop before opening an HTTP listener.

### Sharing a pre-provisioned spam-reputation database

The default is `sqlite_file_permissions = "private"` (the application sets mode
`0600`). Separate rootless instances sharing one SQLite database can explicitly
set `sqlite_file_permissions = "operator_managed"` in `[spam_reputation]` on
Unix. Pre-create the database and parent directory, and grant only the intended
service identities access to the database, directory, and recreated SQLite
sidecars using a dedicated group or named ACLs. The app rejects symlinks and
access for others; it does not change the supplied ACL or create a missing DB.
Configure the directory's default ACL as well, and use one underlying directory
mount for all instances so SQLite locks, WAL, and SHM stay shared.

All applications that open this database must use the shared policy. An older
binary that resets the file to mode `0600` can revoke access for the other
instances on restart, even if they already started successfully.
