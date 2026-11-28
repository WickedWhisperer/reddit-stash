#!/usr/bin/env bash
# Install an upstream rclone build that includes the MEGA backend.
# Safe to call from GitHub Actions (with sudo) or a root Docker build.
set -Eeuo pipefail

as_root() {
    if [[ "$(id -u)" -eq 0 ]]; then
        "$@"
    else
        sudo "$@"
    fi
}

has_mega_backend() {
    command -v rclone >/dev/null 2>&1 || return 1
    rclone help backends 2>&1 | grep -Eiq '^[[:space:]]*mega([[:space:]]|$)'
}

if has_mega_backend; then
    echo "Existing rclone already includes the MEGA backend."
    rclone version
    exit 0
fi

# Ubuntu/Debian packages can omit optional rclone backends. Remove a broken
# distro build before installing the upstream precompiled binary. This also
# avoids the upstream installer deciding that a version-matched distro build
# is already current when it was compiled without MEGA support.
if command -v rclone >/dev/null 2>&1; then
    echo "Existing rclone does not expose the MEGA backend; replacing it."

    package_status=""
    if command -v dpkg-query >/dev/null 2>&1; then
        package_status="$(dpkg-query -W -f='${Status}' rclone 2>/dev/null || true)"
    fi

    if [[ "$package_status" == "install ok installed" ]]; then
        as_root apt-get purge -y rclone
    fi

    # A runner image may have a non-dpkg-managed copy as well.
    if command -v rclone >/dev/null 2>&1; then
        existing_binary="$(command -v rclone)"
        as_root rm -f "$existing_binary"
    fi
    hash -r
fi

if [[ "$(id -u)" -ne 0 ]]; then
    sudo -v
fi

installer="$(mktemp)"
trap 'rm -f "$installer"' EXIT
curl --fail --show-error --silent --location https://rclone.org/install.sh --output "$installer"

if [[ "$(id -u)" -eq 0 ]]; then
    bash "$installer"
else
    sudo bash "$installer"
fi
hash -r

if ! has_mega_backend; then
    echo "::error::The installed rclone binary does not include the MEGA backend." >&2
    echo "Install the official upstream rclone build from https://rclone.org/install/ and check the runner PATH." >&2
    exit 1
fi

rclone version
printf 'Verified: rclone MEGA backend is available.\n'
