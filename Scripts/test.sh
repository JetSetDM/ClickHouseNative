#!/usr/bin/env bash
# Runs all tests against ClickHouse in Docker, with and without compression.
#
#     Scripts/test.sh                 # the default version
#     Scripts/test.sh 24.8 26.9       # several versions
#
# Arguments of `swift test` can be passed in SWIFT_TEST_ARGS, for example SWIFT_TEST_ARGS="--filter TLSTests".
set -euo pipefail
cd "$(dirname "$0")/.."

name="clickhouse-native-test-$$"
port="${CLICKHOUSE_PORT:-19000}"
tls_port="${CLICKHOUSE_TLS_PORT:-19440}"
certificates="$(mktemp -d)"

cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
  rm -rf "$certificates"
}
trap cleanup EXIT

# An authority, a server certificate for localhost and a client certificate.
make_certificates() {
  local days=30
  (
    cd "$certificates"
    openssl req -x509 -newkey rsa:2048 -nodes -days "$days" -subj "/CN=Test CA" -keyout ca.key -out ca.crt
    openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr
    openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days "$days" -out server.crt \
      -extfile <(echo "subjectAltName=DNS:localhost,IP:127.0.0.1")
    openssl req -newkey rsa:2048 -nodes -subj "/CN=client" -keyout client.key -out client.csr
    openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days "$days" -out client.crt
    cat > tls.xml <<'XML'
<clickhouse>
  <tcp_port_secure>9440</tcp_port_secure>
  <openSSL><server>
    <certificateFile>/tls/server.crt</certificateFile>
    <privateKeyFile>/tls/server.key</privateKeyFile>
    <caConfig>/tls/ca.crt</caConfig>
    <verificationMode>relaxed</verificationMode>
  </server></openSSL>
</clickhouse>
XML
    # A user that can log in only with the client certificate, which proves that the driver sends it.
    cat > users.xml <<'XML'
<clickhouse><users><certificate_user>
  <ssl_certificates><common_name>client</common_name></ssl_certificates>
  <networks><ip>::/0</ip></networks>
  <profile>default</profile>
</certificate_user></users></clickhouse>
XML
    echo "<clickhouse></clickhouse>" > no_users.xml
    chmod 644 ./*
    chmod 755 .
  ) >/dev/null 2>&1
}

# ClickHouse 22.2 does not start with a user that has nothing but a certificate.
knows_certificate_users() {
  case "$1" in
    20.* | 21.* | 22.1 | 22.1.* | 22.2 | 22.2.*) return 1 ;;
  esac
}

start_server() {
  local users=users.xml
  knows_certificate_users "$1" || users=no_users.xml
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" -p "127.0.0.1:$port:9000" -p "127.0.0.1:$tls_port:9440" \
    -e CLICKHOUSE_USER=default -e CLICKHOUSE_PASSWORD=default \
    -v "$certificates:/tls:ro" -v "$certificates/tls.xml:/etc/clickhouse-server/config.d/tls.xml:ro" \
    -v "$certificates/$users:/etc/clickhouse-server/users.d/certificate_user.xml:ro" \
    "clickhouse/clickhouse-server:$1" >/dev/null
  for _ in $(seq 60); do
    if docker exec "$name" clickhouse-client --password default --query "SELECT 1" >/dev/null 2>&1; then
      return
    fi
    sleep 1
  done
  docker logs --tail 20 "$name" >&2
  echo "ClickHouse $1 did not start" >&2
  exit 1
}

make_certificates
swift build --build-tests

export CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT="$port" CLICKHOUSE_USER=default CLICKHOUSE_PASSWORD=default
export CLICKHOUSE_DOCKER_CONTAINER_NAME="$name" CLICKHOUSE_TLS_PORT="$tls_port" CLICKHOUSE_TLS_CA_PATH="$certificates/ca.crt"

for version in "${@:-25.9}"; do
  start_server "$version"
  unset CLICKHOUSE_TLS_CLIENT_CERT_PATH CLICKHOUSE_TLS_CLIENT_KEY_PATH
  if knows_certificate_users "$version"; then
    export CLICKHOUSE_TLS_CLIENT_CERT_PATH="$certificates/client.crt" CLICKHOUSE_TLS_CLIENT_KEY_PATH="$certificates/client.key"
  fi
  for compression in 1 0; do
    echo "=== ClickHouse $version, compression $compression"
    # shellcheck disable=SC2086
    CLICKHOUSE_COMPRESSION="$compression" swift test --skip-build --no-parallel ${SWIFT_TEST_ARGS:-}
  done
done
