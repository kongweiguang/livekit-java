#!/usr/bin/env bash
# @author kongweiguang
#
# Downloads, verifies and caches the pinned LiveKit FFI native library on Linux/macOS CI.
# Usage: scripts/download-ffi.sh [--platform <target>] [--stage] [--manifest <path>]

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST_PATH="${ROOT_DIR}/ffi-manifest.properties"
PLATFORM=""
STAGE=0

usage() {
  cat <<'EOF'
Usage: scripts/download-ffi.sh [options]

Options:
  --platform <target>   Target key from ffi-manifest.properties
                        (windows-x86_64, linux-x86_64, linux-aarch64, macos-arm64, macos-x86_64).
                        Defaults to auto-detection from uname.
  --stage               Copy the verified native library into livekit-rtc-natives staging.
  --manifest <path>     Override manifest path (default: <repo>/ffi-manifest.properties).
  -h, --help            Show this help.
EOF
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --platform)
      [ "$#" -ge 2 ] || { echo "Missing value for --platform" >&2; exit 2; }
      PLATFORM="$2"
      shift 2
      ;;
    --stage)
      STAGE=1
      shift
      ;;
    --manifest)
      [ "$#" -ge 2 ] || { echo "Missing value for --manifest" >&2; exit 2; }
      MANIFEST_PATH="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

detect_platform() {
  local os arch
  os="$(uname -s)"
  arch="$(uname -m)"
  case "${os}:${arch}" in
    Linux:x86_64|Linux:amd64) echo "linux-x86_64" ;;
    Linux:aarch64|Linux:arm64) echo "linux-aarch64" ;;
    Darwin:arm64) echo "macos-arm64" ;;
    Darwin:x86_64) echo "macos-x86_64" ;;
    *)
      echo "Unsupported platform: ${os}/${arch}. Pass --platform explicitly." >&2
      exit 1
      ;;
  esac
}

if [ -z "${PLATFORM}" ]; then
  PLATFORM="$(detect_platform)"
fi

if [ ! -f "${MANIFEST_PATH}" ]; then
  echo "Manifest not found: ${MANIFEST_PATH}" >&2
  exit 1
fi

manifest_get() {
  local key="$1" value
  value="$(grep -E "^${key}=" "${MANIFEST_PATH}" | tail -n 1 | cut -d= -f2- | tr -d '\r')"
  if [ -z "${value}" ]; then
    echo "Missing manifest property: ${key}" >&2
    exit 1
  fi
  printf '%s' "${value}"
}

sha256_file() {
  local file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${file}" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "${file}" | awk '{print $1}'
  else
    echo "No SHA-256 tool found (need sha256sum or shasum)." >&2
    exit 1
  fi
}

VERSION="$(manifest_get 'livekit.ffi.version')"
ASSET_NAME="$(manifest_get "target.${PLATFORM}.asset")"
LIBRARY_NAME="$(manifest_get "target.${PLATFORM}.library")"
ASSET_URL="$(manifest_get "target.${PLATFORM}.url")"
EXPECTED_SHA="$(manifest_get "target.${PLATFORM}.sha256" | tr '[:upper:]' '[:lower:]')"

CACHE_DIR="${ROOT_DIR}/.ffi-cache/${VERSION}/${PLATFORM}"
ARCHIVE_PATH="${CACHE_DIR}/${ASSET_NAME}"
LIBRARY_PATH="${CACHE_DIR}/${LIBRARY_NAME}"
mkdir -p "${CACHE_DIR}"

TMP_DOWNLOAD=""
EXTRACT_DIR=""
TMP_LIBRARY=""
cleanup() {
  [ -n "${TMP_DOWNLOAD}" ] && rm -f "${TMP_DOWNLOAD}" || true
  [ -n "${EXTRACT_DIR}" ] && rm -rf "${EXTRACT_DIR}" || true
  [ -n "${TMP_LIBRARY}" ] && rm -f "${TMP_LIBRARY}" || true
}
trap cleanup EXIT

ARCHIVE_VERIFIED=0
if [ -f "${ARCHIVE_PATH}" ]; then
  CACHED_SHA="$(sha256_file "${ARCHIVE_PATH}" | tr '[:upper:]' '[:lower:]')"
  if [ "${CACHED_SHA}" = "${EXPECTED_SHA}" ]; then
    ARCHIVE_VERIFIED=1
    echo "Using verified cached archive: ${ARCHIVE_PATH}"
  else
    echo "Cached archive checksum mismatch, removing: ${ARCHIVE_PATH}" >&2
    rm -f "${ARCHIVE_PATH}"
  fi
fi

if [ "${ARCHIVE_VERIFIED}" -eq 0 ]; then
  TMP_DOWNLOAD="${ARCHIVE_PATH}.download.$$"
  rm -f "${TMP_DOWNLOAD}"
  echo "Downloading ${ASSET_URL}"
  if command -v curl >/dev/null 2>&1; then
    curl -fL --retry 3 --retry-delay 2 -o "${TMP_DOWNLOAD}" "${ASSET_URL}"
  elif command -v wget >/dev/null 2>&1; then
    wget -O "${TMP_DOWNLOAD}" "${ASSET_URL}"
  else
    echo "Neither curl nor wget is available for download." >&2
    exit 1
  fi

  ACTUAL_SHA="$(sha256_file "${TMP_DOWNLOAD}" | tr '[:upper:]' '[:lower:]')"
  if [ "${ACTUAL_SHA}" != "${EXPECTED_SHA}" ]; then
    echo "SHA-256 verification failed for ${ASSET_NAME}: expected ${EXPECTED_SHA}, got ${ACTUAL_SHA}" >&2
    exit 1
  fi
  mv -f "${TMP_DOWNLOAD}" "${ARCHIVE_PATH}"
  TMP_DOWNLOAD=""
  echo "Verified SHA-256: ${EXPECTED_SHA}"
fi

# Always extract the trusted library bytes from the SHA-256-verified archive
# and compare them against any existing extracted file. A cached library is
# never trusted solely because the file exists; corruption is repaired.
EXTRACT_DIR="${CACHE_DIR}/.extract.$$"
rm -rf "${EXTRACT_DIR}"
mkdir -p "${EXTRACT_DIR}"
if command -v unzip >/dev/null 2>&1; then
  unzip -q -o "${ARCHIVE_PATH}" -d "${EXTRACT_DIR}"
elif command -v python3 >/dev/null 2>&1; then
  python3 -m zipfile -e "${ARCHIVE_PATH}" "${EXTRACT_DIR}"
else
  echo "Neither unzip nor python3 is available for extraction." >&2
  exit 1
fi
FOUND_LIB="$(find "${EXTRACT_DIR}" -type f -name "${LIBRARY_NAME}" | head -n 1 || true)"
if [ -z "${FOUND_LIB}" ]; then
  echo "Native library '${LIBRARY_NAME}' not found in archive ${ASSET_NAME}." >&2
  find "${EXTRACT_DIR}" -type f >&2 || true
  exit 1
fi
TMP_LIBRARY="${CACHE_DIR}/.${LIBRARY_NAME}.verify.$$"
rm -f "${TMP_LIBRARY}"
cp -f "${FOUND_LIB}" "${TMP_LIBRARY}"
rm -rf "${EXTRACT_DIR}"
EXTRACT_DIR=""
EXTRACTED_SHA="$(sha256_file "${TMP_LIBRARY}" | tr '[:upper:]' '[:lower:]')"
NEEDS_REPLACE=1
if [ -f "${LIBRARY_PATH}" ]; then
  EXISTING_SHA="$(sha256_file "${LIBRARY_PATH}" | tr '[:upper:]' '[:lower:]')"
  if [ "${EXISTING_SHA}" = "${EXTRACTED_SHA}" ]; then
    NEEDS_REPLACE=0
    echo "Verified cached native library against archive: ${LIBRARY_PATH}"
  else
    echo "Cached native library checksum mismatch, repairing: ${LIBRARY_PATH}" >&2
  fi
fi
if [ "${NEEDS_REPLACE}" -eq 1 ]; then
  mv -f "${TMP_LIBRARY}" "${LIBRARY_PATH}"
  TMP_LIBRARY=""
  echo "Extracted verified native library: ${LIBRARY_PATH}"
else
  rm -f "${TMP_LIBRARY}"
  TMP_LIBRARY=""
fi

if [ "${STAGE}" -eq 1 ]; then
  STAGE_DIR="${ROOT_DIR}/livekit-rtc-natives/staging/${PLATFORM}"
  mkdir -p "${STAGE_DIR}"
  cp -f "${LIBRARY_PATH}" "${STAGE_DIR}/${LIBRARY_NAME}"
  echo "Staged native library: ${STAGE_DIR}/${LIBRARY_NAME}"
fi

echo "Platform: ${PLATFORM}"
echo "Library:  ${LIBRARY_PATH}"
echo "SHA-256:  ${EXPECTED_SHA}"
