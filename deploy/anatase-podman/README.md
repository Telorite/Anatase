# Anatase: rootless Podman (staging first)

This is an alternate package of the **same checked release binaries**, not a
second Cargo build or another database deployment. In GitHub Actions run the
existing release workflow with the reviewed ref, **package_oci=true** and
**deploy=false**. The build reuses the required exact-SHA CI checks and verified
release bundle; it uploads an OCI archive and provenance only. It never pushes
to a registry, logs into a server, creates a deployment tag, or switches a bot.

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
`yt-dlp` runtime; it is not installed here. MCP helper binaries are bundled,
but its non-polling sidecar, public port/ACL and child configuration require
separate reviewed wiring. Keep these profiles on the native deployment
until their equivalent container paths pass staging.
