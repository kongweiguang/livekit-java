#!/usr/bin/env bash
# @author kongweiguang
#
# Downloads, verifies and caches pinned LiveKit FFI native libraries on Linux/macOS.
# Usage: scripts/download-ffi.sh [--platform <target> | --all] [--stage] [--manifest <path>]

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST_PATH="${ROOT_DIR}/ffi-manifest.properties"
PLATFORM=""
ALL=0
STAGE=0

usage() {
  cat <<'EOF'
Usage: scripts/download-ffi.sh [options]

Options:
  --platform <target>   Target key from ffi-manifest.properties
                        (windows-x86_64, linux-x86_64, linux-aarch64, macos-arm64, macos-x86_64).
                        Defaults to auto-detection from uname.
  --all                 Download, verify and cache every target listed in the manifest
                        ("targets" property). Cannot be combined with --platform.
  --stage               Copy each verified native library into livekit-rtc-natives staging.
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
    --all)
      ALL=1
      shift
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

if [ "${ALL}" -eq 1 ] && [ -n "${PLATFORM}" ]; then
  echo "--all and --platform cannot be combined." >&2
  exit 2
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

TMP_DOWNLOAD=""
EXTRACT_DIR=""
TMP_LIBRARY=""
cleanup() {
  [ -n "${TMP_DOWNLOAD}" ] && rm -f "${TMP_DOWNLOAD}" || true
  [ -n "${EXTRACT_DIR}" ] && rm -rf "${EXTRACT_DIR}" || true
  [ -n "${TMP_LIBRARY}" ] && rm -f "${TMP_LIBRARY}" || true
}
trap cleanup EXIT

# Downloads, verifies, caches and optionally stages the native library for one platform.
process_platform() {
  local platform="$1"
  local version asset_name library_name asset_url expected_sha
  local cache_dir archive_path library_path
  local archive_verified=0 cached_sha actual_sha
  local extract_dir found_lib extracted_sha existing_sha needs_replace=1
  local stage_dir

  TMP_DOWNLOAD=""
  EXTRACT_DIR=""
  TMP_LIBRARY=""

  version="$(manifest_get 'livekit.ffi.version')"
  asset_name="$(manifest_get "target.${platform}.asset")"
  library_name="$(manifest_get "target.${platform}.library")"
  asset_url="$(manifest_get "target.${platform}.url")"
  expected_sha="$(manifest_get "target.${platform}.sha256" | tr '[:upper:]' '[:lower:]')"

  cache_dir="${ROOT_DIR}/.ffi-cache/${version}/${platform}"
  archive_path="${cache_dir}/${asset_name}"
  library_path="${cache_dir}/${library_name}"
  mkdir -p "${cache_dir}"

  if [ -f "${archive_path}" ]; then
    cached_sha="$(sha256_file "${archive_path}" | tr '[:upper:]' '[:lower:]')"
    if [ "${cached_sha}" = "${expected_sha}" ]; then
      archive_verified=1
      echo "Using verified cached archive: ${archive_path}"
    else
      echo "Cached archive checksum mismatch, removing: ${archive_path}" >&2
      rm -f "${archive_path}"
    fi
  fi

  if [ "${archive_verified}" -eq 0 ]; then
    TMP_DOWNLOAD="${archive_path}.download.$$"
    rm -f "${TMP_DOWNLOAD}"
    echo "Downloading ${asset_url}"
    if command -v curl >/dev/null 2>&1; then
      curl -fL --retry 3 --retry-delay 2 -o "${TMP_DOWNLOAD}" "${asset_url}"
    elif command -v wget >/dev/null 2>&1; then
      wget -O "${TMP_DOWNLOAD}" "${asset_url}"
    else
      echo "Neither curl nor wget is available for download." >&2
      exit 1
    fi

    actual_sha="$(sha256_file "${TMP_DOWNLOAD}" | tr '[:upper:]' '[:lower:]')"
    if [ "${actual_sha}" != "${expected_sha}" ]; then
      echo "SHA-256 verification failed for ${asset_name}: expected ${expected_sha}, got ${actual_sha}" >&2
      exit 1
    fi
    mv -f "${TMP_DOWNLOAD}" "${archive_path}"
    TMP_DOWNLOAD=""
    echo "Verified SHA-256: ${expected_sha}"
  fi

  # Always extract the trusted library bytes from the SHA-256-verified archive
  # and compare them against any existing extracted file. A cached library is
  # never trusted solely because the file exists; corruption is repaired.
  EXTRACT_DIR="${cache_dir}/.extract.$$"
  rm -rf "${EXTRACT_DIR}"
  mkdir -p "${EXTRACT_DIR}"
  if command -v unzip >/dev/null 2>&1; then
    unzip -q -o "${archive_path}" -d "${EXTRACT_DIR}"
  elif command -v python3 >/dev/null 2>&1; then
    python3 -m zipfile -e "${archive_path}" "${EXTRACT_DIR}"
  else
    echo "Neither unzip nor python3 is available for extraction." >&2
    exit 1
  fi
  found_lib="$(find "${EXTRACT_DIR}" -type f -name "${library_name}" | head -n 1 || true)"
  if [ -z "${found_lib}" ]; then
    echo "Native library '${library_name}' not found in archive ${asset_name}." >&2
    find "${EXTRACT_DIR}" -type f >&2 || true
    exit 1
  fi
  TMP_LIBRARY="${cache_dir}/.${library_name}.verify.$$"
  rm -f "${TMP_LIBRARY}"
  cp -f "${found_lib}" "${TMP_LIBRARY}"
  rm -rf "${EXTRACT_DIR}"
  EXTRACT_DIR=""
  extracted_sha="$(sha256_file "${TMP_LIBRARY}" | tr '[:upper:]' '[:lower:]')"
  needs_replace=1
  if [ -f "${library_path}" ]; then
    existing_sha="$(sha256_file "${library_path}" | tr '[:upper:]' '[:lower:]')"
    if [ "${existing_sha}" = "${extracted_sha}" ]; then
      needs_replace=0
      echo "Verified cached native library against archive: ${library_path}"
    else
      echo "Cached native library checksum mismatch, repairing: ${library_path}" >&2
    fi
  fi
  if [ "${needs_replace}" -eq 1 ]; then
    mv -f "${TMP_LIBRARY}" "${library_path}"
    TMP_LIBRARY=""
    echo "Extracted verified native library: ${library_path}"
  else
    rm -f "${TMP_LIBRARY}"
    TMP_LIBRARY=""
  fi

  if [ "${STAGE}" -eq 1 ]; then
    stage_dir="${ROOT_DIR}/livekit-rtc-natives/staging/${platform}"
    mkdir -p "${stage_dir}"
    cp -f "${library_path}" "${stage_dir}/${library_name}"
    echo "Staged native library: ${stage_dir}/${library_name}"
  fi

  echo "Platform: ${platform}"
  echo "Library:  ${library_path}"
  echo "SHA-256:  ${expected_sha}"
}

if [ "${ALL}" -eq 1 ]; then
  targets_csv="$(manifest_get 'targets')"
  IFS=',' read -r -a target_list <<< "${targets_csv}"
else
  if [ -z "${PLATFORM}" ]; then
    PLATFORM="$(detect_platform)"
  fi
  target_list=("${PLATFORM}")
fi

processed=0
for target in "${target_list[@]}"; do
  target="$(printf '%s' "${target}" | tr -d '[:space:]')"
  [ -n "${target}" ] || continue
  process_platform "${target}"
  processed=$((processed + 1))
done

if [ "${processed}" -eq 0 ]; then
  echo "No download targets resolved." >&2
  exit 1
fi
