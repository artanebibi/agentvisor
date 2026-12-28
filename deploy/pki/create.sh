#!/usr/bin/env bash
set -euo pipefail

dir=${1:-.pki}
mkdir -p "$dir/ca" "$dir/witness"
cat > "$dir/openssl.cnf" <<'CONF'
[req]
distinguished_name = name
prompt = no
[name]
CN = agentvisor-ca
[ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash
[witness]
basicConstraints = CA:FALSE
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = DNS:agentvisor-witness,DNS:localhost,IP:127.0.0.1
CONF
export OPENSSL_CONF="$dir/openssl.cnf"

if [ ! -s "$dir/ca/tls.crt" ]; then
  openssl genrsa -out "$dir/ca/tls.key" 2048
  openssl req -x509 -new -days 3650 -config "$OPENSSL_CONF" -extensions ca -key "$dir/ca/tls.key" -out "$dir/ca/tls.crt"
  rm -f "$dir/witness/tls.crt"
fi

if [ ! -s "$dir/witness/tls.crt" ]; then
  openssl genrsa -out "$dir/witness/tls.key" 2048
  openssl req -new -config "$OPENSSL_CONF" -subj "/CN=agentvisor-witness" -key "$dir/witness/tls.key" -out "$dir/witness/csr"
  openssl x509 -req -days 3650 -in "$dir/witness/csr" -CA "$dir/ca/tls.crt" -CAkey "$dir/ca/tls.key" \
    -set_serial "$(date +%s)" -extfile "$OPENSSL_CONF" -extensions witness -out "$dir/witness/tls.crt"
  rm "$dir/witness/csr"
  cp "$dir/ca/tls.crt" "$dir/witness/ca.crt"
fi
openssl verify -CAfile "$dir/ca/tls.crt" "$dir/witness/tls.crt"
