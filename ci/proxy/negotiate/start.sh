#!/usr/bin/env bash
# Copyright (c) 2026 Databricks, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Throwaway Kerberos realm + squid Negotiate proxy for the `proxy-negotiate`
# tests. Runs unprivileged with everything under DIR; principals get random
# keys and nothing is committed. Needs krb5-kdc, krb5-admin-server, krb5-user
# and squid (with negotiate_kerberos_auth). Writes DIR/env (KEY=VALUE lines
# for $GITHUB_ENV); stop with ci/proxy/negotiate/stop.sh DIR.
#
#   ci/proxy/negotiate/start.sh DIR
#
# Ports and realm: NEGOTIATE_KDC_PORT (48088), NEGOTIATE_PROXY_PORT (48128,
# Negotiate required), NEGOTIATE_OPEN_PROXY_PORT (48129, no auth),
# NEGOTIATE_REALM (KERNEL.TEST). NEGOTIATE_ALLOW_DOMAINS (squid dstdomain
# list) adds CONNECT targets beyond 127.0.0.1, e.g. ".databricks.com".
set -euo pipefail

dir=$(mkdir -p "$1" && cd "$1" && pwd)
realm=${NEGOTIATE_REALM:-KERNEL.TEST}
kdc_port=${NEGOTIATE_KDC_PORT:-48088}
neg_port=${NEGOTIATE_PROXY_PORT:-48128}
open_port=${NEGOTIATE_OPEN_PROXY_PORT:-48129}
allow=${NEGOTIATE_ALLOW_DOMAINS:-localhost}
helper=${NEGOTIATE_SQUID_HELPER:-/usr/lib/squid/negotiate_kerberos_auth}
mkdir -p "$dir/kdc" "$dir/ccache" "$dir/rcache" "$dir/squid"
chmod 700 "$dir/kdc" "$dir/ccache" "$dir/rcache"

cat > "$dir/krb5.conf" <<EOF
[libdefaults]
 default_realm = $realm
 dns_lookup_kdc = false
 dns_lookup_realm = false
 rdns = false
 dns_canonicalize_hostname = false
 udp_preference_limit = 1
 forwardable = false
[realms]
 $realm = {
  kdc = 127.0.0.1:$kdc_port
 }
[domain_realm]
 localhost = $realm
EOF

cat > "$dir/kdc/kdc.conf" <<EOF
[kdcdefaults]
 kdc_ports = $kdc_port
 kdc_tcp_ports = $kdc_port
[realms]
 $realm = {
  database_name = $dir/kdc/principal
  acl_file = $dir/kdc/kadm5.acl
  key_stash_file = $dir/kdc/stash
  max_life = 10h 0m 0s
  supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
 }
[logging]
 kdc = FILE:$dir/kdc/kdc.log
EOF
: > "$dir/kdc/kadm5.acl"

export KRB5_CONFIG=$dir/krb5.conf KRB5_KDC_PROFILE=$dir/kdc/kdc.conf
if [ ! -f "$dir/kdc/principal" ]; then
  kdb5_util create -s -r "$realm" -P "$(head -c 32 /dev/urandom | base64)" > "$dir/kdc/create.log"
  for p in "alice@$realm" "HTTP/localhost@$realm"; do
    kadmin.local -r "$realm" -q "addprinc -randkey $p" > /dev/null
  done
  kadmin.local -r "$realm" -q "ktadd -k $dir/kdc/alice.keytab alice@$realm" > /dev/null
  kadmin.local -r "$realm" -q "ktadd -k $dir/kdc/http.keytab HTTP/localhost@$realm" > /dev/null
  chmod 600 "$dir/kdc/"*.keytab
fi
nohup krb5kdc -n -P "$dir/kdc/krb5kdc.pid" > "$dir/kdc/krb5kdc.out" 2>&1 &
echo $! > "$dir/kdc/pid"

# The acceptor's replay cache stays on (the default), as in production.
cat > "$dir/squid/squid.conf" <<EOF
http_port 127.0.0.1:$neg_port name=negport
http_port 127.0.0.1:$open_port name=openport
pid_filename $dir/squid/squid.pid
cache_log $dir/squid/cache.log
logformat negotiate %ts.%03tu lport=%lp %Ss/%03>Hs %rm %ru user=%un ua="%{User-Agent}>h"
access_log stdio:$dir/squid/access.log negotiate
cache deny all
cache_mem 8 MB
coredump_dir $dir/squid
netdb_filename none
pinger_enable off
shutdown_lifetime 1 seconds
auth_param negotiate program $helper -s HTTP/localhost@$realm -k $dir/kdc/http.keytab -c $dir/rcache
auth_param negotiate children 5 startup=1 idle=1
auth_param negotiate keep_alive on
acl negport myportname negport
acl openport myportname openport
acl local_dst dst 127.0.0.1
acl allowed_dst dstdomain $allow
acl authed proxy_auth REQUIRED
http_access deny !local_dst !allowed_dst
http_access allow openport
http_access allow negport authed
http_access deny all
EOF
squid -k parse -f "$dir/squid/squid.conf" > "$dir/squid/parse.log" 2>&1
nohup squid -N -f "$dir/squid/squid.conf" > "$dir/squid/squid.out" 2>&1 &
echo $! > "$dir/squid/pid"

for port in "$kdc_port" "$neg_port" "$open_port"; do
  for _ in $(seq 50); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2> /dev/null && break
    sleep 0.2
  done
done

# Credential caches: valid, expired (10 s lifetime) and missing.
kinit -l 10s -k -t "$dir/kdc/alice.keytab" -c "FILE:$dir/ccache/expired" "alice@$realm"
expired_at=$((SECONDS + 11))
kinit -k -t "$dir/kdc/alice.keytab" -c "FILE:$dir/ccache/valid" "alice@$realm"

cat > "$dir/env" <<EOF
KRB5_CONFIG=$dir/krb5.conf
KRB5CCNAME=FILE:$dir/ccache/valid
NEGOTIATE_FIXTURE_DIR=$dir
NEGOTIATE_REALM=$realm
NEGOTIATE_PROXY_URL=http://localhost:$neg_port
NEGOTIATE_OPEN_PROXY_URL=http://localhost:$open_port
NEGOTIATE_PROXY_ACCESS_LOG=$dir/squid/access.log
EOF
while [ "$SECONDS" -lt "$expired_at" ]; do sleep 1; done
echo "negotiate fixture ready in $dir (realm $realm, proxy :$neg_port, open :$open_port)"
