#!/usr/bin/env bash
# Package the existing exact-CI-SHA release into an OCI archive, no publishing.
set -euo pipefail
bundle=$(realpath -- "${1:?release bundle dir}")
output=$(realpath -m -- "${2:?new output directory}")
commit=${3:?source commit}
base=${ANATASE_OCI_RUNTIME_IMAGE:-docker.io/library/ubuntu:24.04}
[[ "$commit" =~ ^[0-9a-f]{40}$ ]]
[[ ! -e "$output" ]]
recipe=$(dirname -- "$(realpath -- "${BASH_SOURCE[0]}")")
[[ -f "$bundle/BUILD_INFO.txt" ]]
[[ "$(sed -n '2p' "$bundle/BUILD_INFO.txt")" == "$commit" ]] || {
    echo 'Release artifact commit does not match the requested OCI revision' >&2
    exit 1
}
stage=$(mktemp -d)
trap 'rm -rf -- "$stage"' EXIT
cp -a -- "$bundle" "$stage/dist"
# Verify in a staging copy: the canonical verifier normalizes executable bits.
bash "$stage/dist/release_bundle.sh" verify "$stage/dist"
install -m 0644 "$recipe/Containerfile" "$stage/Containerfile"
install -m 0755 "$recipe/start-anatase" "$stage/start-anatase"
tag="localhost/anatase:$commit"
if ! podman image exists "$base"; then
    podman pull "$base"
fi
base_id=$(podman image inspect --format '{{.Id}}' "$base")
base_digest=$(podman image inspect --format '{{.Digest}}' "$base")
podman build --format oci --pull=never -t "$tag" \
    --build-arg "RUNTIME_IMAGE=$base_id" --build-arg "SOURCE_COMMIT=$commit" "$stage"
image_id=$(podman image inspect --format '{{.Id}}' "$tag")
mkdir -- "$output"
archive="$output/anatase-$commit.oci.tar"
podman save --format oci-archive -o "$archive" "$tag"
# The standard OCI importer verifies the archive format before making it usable.
podman load -i "$archive" >/dev/null
test "$(podman image inspect --format '{{.Id}}' "$tag")" = "$image_id"
python3 - "$output" "$commit" "$base" "$base_digest" "$base_id" "$image_id" <<'OCDATA'
import hashlib
import json
import pathlib
import sys
import tarfile

output, commit, base, base_digest, base_id, image_id = sys.argv[1:]
output = pathlib.Path(output)
archive = output / f"anatase-{commit}.oci.tar"


def canonical(digest):
    return digest if digest.startswith("sha256:") else f"sha256:{digest}"


with tarfile.open(archive, "r:") as tar:
    # Podman now owns archive validation. Read the OCI root's digest for the
    # handoff (it can differ from the storage manifest before `podman save`).
    with tar.extractfile("index.json") as index:
        manifest_desc, = json.load(index)["manifests"]

with archive.open("rb") as stream:
    archive_sha = hashlib.file_digest(stream, "sha256").hexdigest()
(output / "oci-provenance.json").write_text(json.dumps({
    "source_commit": commit,
    "archive_sha256": archive_sha,
    "oci_manifest_digest": manifest_desc["digest"],
    "image_id": canonical(image_id),
    "runtime_base_ref": base,
    "runtime_base_manifest_digest": base_digest,
    "runtime_base_image_id": canonical(base_id),
}, indent=2) + "\n")
(output / "SHA256SUMS").write_text(f"{archive_sha}  {archive.name}\n")
OCDATA
