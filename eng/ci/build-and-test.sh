#!/usr/bin/env bash
# Builds the library and its tests on Ubuntu, runs the unit tests and, when SIGNALR_TEST_URL points at
# a running test/e2e/server, the end-to-end tests. CI runs exactly this; locally, for example:
#
#   docker run --rm -v "$PWD":/src -w /src ubuntu:26.04 eng/ci/build-and-test.sh --install-deps
#
# Environment: BUILD_DIR (default build.ci), BUILD_TYPE (default Debug), SIGNALR_TEST_URL (optional).
set -euo pipefail

install_deps=false
for arg in "$@"; do
  case "${arg}" in
    --install-deps) install_deps=true ;;
    *) echo "usage: $0 [--install-deps]" >&2; exit 2 ;;
  esac
done

if [[ "${install_deps}" == true ]]; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update
  # Ubuntu 22.04 has no msgpack-cxx yet; its libmsgpack-dev (msgpack 3) carries the same C++ headers.
  msgpack_dev=libmsgpack-cxx-dev
  if [[ -z "$(apt-cache --names-only search '^libmsgpack-cxx-dev$')" ]]; then
    msgpack_dev=libmsgpack-dev
  fi
  apt-get install -y --no-install-recommends build-essential cmake ninja-build git ca-certificates \
    libboost-dev libssl-dev libjsoncpp-dev "${msgpack_dev}"
fi

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
build_dir="${BUILD_DIR:-${repo_root}/build.ci}"

if [[ ! -f "${repo_root}/submodules/googletest/CMakeLists.txt" ]]; then
  git -C "${repo_root}" submodule update --init submodules/googletest
fi

cmake -S "${repo_root}" -B "${build_dir}" -G Ninja \
  -DCMAKE_BUILD_TYPE="${BUILD_TYPE:-Debug}" \
  -DUSE_MSGPACK=ON \
  -DBUILD_TESTING=ON \
  -DBUILD_SAMPLES=ON \
  -DJSONCPP_LIB=jsoncpp_lib
cmake --build "${build_dir}" --parallel

timeout 900 "${build_dir}/bin/signalrclienttests"

if [[ -n "${SIGNALR_TEST_URL:-}" ]]; then
  timeout 300 "${build_dir}/bin/signalrclient_e2e_tests"
else
  echo "SIGNALR_TEST_URL is not set; skipping the end-to-end tests"
fi
