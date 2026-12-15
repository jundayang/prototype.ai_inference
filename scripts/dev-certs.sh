#!/bin/sh
set -eu
umask 077
cert_dir="${1:-.dev-certs}"
mkdir -p "$cert_dir"
if [ -e "$cert_dir/ca.key" ]; then echo 'Certificate directory already initialized; use a new directory.' >&2; exit 1; fi
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$cert_dir/ca.key" -out "$cert_dir/ca.pem" -days 7 -subj '/CN=Development CA' >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$cert_dir/server.key" -out "$cert_dir/server.csr" -subj '/CN=localhost' >/dev/null 2>&1
cat > "$cert_dir/server.ext" <<'EXT'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EXT
openssl x509 -req -in "$cert_dir/server.csr" -CA "$cert_dir/ca.pem" -CAkey "$cert_dir/ca.key" -CAserial "$cert_dir/ca.srl" -CAcreateserial -out "$cert_dir/server.pem" -days 7 -extfile "$cert_dir/server.ext" >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$cert_dir/router.key" -out "$cert_dir/router.csr" -subj '/CN=inference-router' >/dev/null 2>&1
printf 'extendedKeyUsage=clientAuth\n' > "$cert_dir/router.ext"
openssl x509 -req -in "$cert_dir/router.csr" -CA "$cert_dir/ca.pem" -CAkey "$cert_dir/ca.key" -CAserial "$cert_dir/ca.srl" -CAcreateserial -out "$cert_dir/router.pem" -days 7 -extfile "$cert_dir/router.ext" >/dev/null 2>&1
cat "$cert_dir/router.pem" "$cert_dir/router.key" > "$cert_dir/router-identity.pem"
echo "Generated development certificates in $cert_dir (valid 7 days)."
