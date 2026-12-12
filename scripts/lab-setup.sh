#!/usr/bin/env bash
# One-shot set-up of a laboratory PC (WSL2 Ubuntu, no administrator rights), issue #1.
# The lab PCs are erased at shutdown, so this runs at the start of every session, on every PC.
#
#   curl -fsSL https://raw.githubusercontent.com/PIE-data/stage_3/main/scripts/lab-setup.sh | \
#     HOSTS="10.22.146.109 10.22.146.108 10.22.146.107 10.22.146.106 10.22.146.105" bash
#
# HOSTS (required): LAN IPv4 addresses of the cluster PCs, separated by spaces. The first one is
#   the gateway, corpus mirror and load client; the first three are the Consul servers. Node ids
#   are lab-pc-<last octet>. The same order must be used on every PC.
# LABKIT (optional): where the lab-kit files come from.
#   - path of the OneDrive zip or of a folder with worker.jar, bench-client.jar and (gateway
#     only) corpus-tier1000.tar.gz, e.g. LABKIT=/mnt/c/Users/Entrar/Downloads/OneDrive_1_12-12-2026.zip
#   - or http://<gateway IP>:8090 once the gateway serves ~/labkit (see the end of the output).
#   Default: http://<first HOSTS address>:8090.
# REF (optional): repository commit or branch to check out, default origin/main.
# NGINX (optional): 1 = install nginx; default 1 on the gateway PC only.
#
# What it does (each step is skipped when already done): .wslconfig with mirrored networking,
# Temurin 17, Consul 1.21.5, Consul Template 0.43.1, nginx (micromamba, conda-forge), repository,
# jars, ~/hosts.json, ~/s3env.sh, corpus mirror on the gateway. It prints a check at the end.
set -euo pipefail

: "${HOSTS:?set HOSTS to the LAN IPv4 addresses of the cluster PCs, gateway first}"
REF="${REF:-origin/main}"
REPO_URL="https://github.com/PIE-data/stage_3.git"
CONSUL_VERSION=1.21.5
CONSUL_TEMPLATE_VERSION=0.43.1
BIN="$HOME/.local/share/pie-stage3/bin"
JDK="$HOME/.local/opt/temurin-17"
REPO="$HOME/stage_3"

read -r -a ADDRS <<<"$HOSTS"
[ "${#ADDRS[@]}" -ge 2 ] || { echo "HOSTS needs at least two addresses" >&2; exit 1; }
GATEWAY_IP="${ADDRS[0]}"
LABKIT="${LABKIT:-http://$GATEWAY_IP:8090}"
step() { printf '\n== %s\n' "$*"; }

# 1. Mirrored WSL networking: without it WSL has a private 172.x address the other PCs cannot reach.
step "network"
MY_IP=""
for a in "${ADDRS[@]}"; do
  if ip -4 addr show | grep -qF "inet $a/"; then MY_IP="$a"; fi
done
if [ -z "$MY_IP" ]; then
  WINPROFILE=$(wslpath "$(cmd.exe /c 'echo %USERPROFILE%' 2>/dev/null | tr -d '\r')")
  if ! grep -qs 'networkingMode=mirrored' "$WINPROFILE/.wslconfig"; then
    printf '[wsl2]\nnetworkingMode=mirrored\n' >"$WINPROFILE/.wslconfig"
    echo "wrote $WINPROFILE/.wslconfig"
  fi
  echo "This PC has none of the HOSTS addresses: $(ip -4 addr show | grep -o 'inet [0-9.]*' | tr '\n' ' ')"
  echo "In PowerShell run: wsl --shutdown ; wsl -d Ubuntu-24.04   then run this script again."
  exit 2
fi
NODE="lab-pc-${MY_IP##*.}"
if [ "$MY_IP" = "$GATEWAY_IP" ]; then ROLE=gateway; else ROLE=worker; fi
NGINX="${NGINX:-$([ "$ROLE" = gateway ] && echo 1 || echo 0)}"
echo "node $NODE ($MY_IP), $ROLE, host $(hostname)"

# 2. Java 17 (Adoptium tarball, SHA-256 checked).
step "java"
if [ ! -x "$JDK/bin/java" ]; then
  api='https://api.adoptium.net/v3/binary/latest/17/ga/linux/x64/jdk/hotspot/normal/eclipse'
  url=$(curl -fsS -o /dev/null -w '%{redirect_url}' "$api")
  curl -fL --retry 3 -s "$url" -o /tmp/temurin17.tar.gz
  expected=$(curl -fsSL "$url.sha256.txt" | awk 'NR==1 {print $1}')
  echo "$expected  /tmp/temurin17.tar.gz" | sha256sum -c -
  mkdir -p "$JDK"
  tar -xzf /tmp/temurin17.tar.gz -C "$JDK" --strip-components=1
fi
"$JDK/bin/java" -version 2>&1 | head -1

# 3. Consul and Consul Template (HashiCorp zips, SHA-256 checked; unzip is not installed).
hashicorp() {
  local name=$1 version=$2 flag=-version
  [ "$name" = consul ] && flag=version
  if [ ! -x "$BIN/$name" ] || ! "$BIN/$name" "$flag" 2>&1 | grep -qF "$version"; then
    local base="https://releases.hashicorp.com/$name/$version"
    (cd /tmp && curl -fsSLO "$base/${name}_${version}_linux_amd64.zip" \
      && curl -fsSLO "$base/${name}_${version}_SHA256SUMS" \
      && grep "${name}_${version}_linux_amd64.zip" "${name}_${version}_SHA256SUMS" | sha256sum -c -)
    python3 -m zipfile -e "/tmp/${name}_${version}_linux_amd64.zip" "$BIN/"
    chmod +x "$BIN/$name"
  fi
  "$BIN/$name" "$flag" 2>&1 | head -1
}
step "consul"
mkdir -p "$BIN"
hashicorp consul "$CONSUL_VERSION"
hashicorp consul-template "$CONSUL_TEMPLATE_VERSION"

# 4. nginx (gateway and mirror PC): micromamba environment, because conda fails on the lab PCs.
#    conda-forge nginx execs ../sbin/nginx, so a symlink does not work: use a wrapper.
if [ "$NGINX" = 1 ]; then
  step "nginx"
  if [ ! -x "$HOME/nginx-env/sbin/nginx" ]; then
    (cd "$HOME" && curl -Ls https://micro.mamba.pm/api/micromamba/linux-64/latest | tar -xj bin/micromamba)
    "$HOME/bin/micromamba" create -y -q -p "$HOME/nginx-env" -c conda-forge --override-channels nginx
  fi
  printf '#!/bin/sh\nexec %s/nginx-env/sbin/nginx "$@"\n' "$HOME" >"$BIN/nginx"
  chmod +x "$BIN/nginx"
  "$BIN/nginx" -v 2>&1
fi

# 5. Repository at REF.
step "repository"
[ -d "$REPO/.git" ] || git clone -q "$REPO_URL" "$REPO"
git -C "$REPO" fetch -q origin
git -C "$REPO" checkout -q --detach "$REF"
git -C "$REPO" log --oneline -1

# 6. Lab-kit: jars (every PC) and corpus (gateway). Maven is not available in WSL.
step "lab-kit"
KIT="$HOME/labkit"
mkdir -p "$KIT"
case "$LABKIT" in
  http://*)
    for f in worker.jar bench-client.jar; do curl -fsS -o "$KIT/$f" "$LABKIT/$f"; done ;;
  *.zip)
    python3 -m zipfile -e "$LABKIT" "$KIT/" ;;
  *)
    cp "$LABKIT"/worker.jar "$LABKIT"/bench-client.jar "$KIT/"
    if [ -f "$LABKIT/corpus-tier1000.tar.gz" ]; then cp "$LABKIT/corpus-tier1000.tar.gz" "$KIT/"; fi ;;
esac
# A zip may contain a top-level folder: move the files up.
for f in worker.jar bench-client.jar corpus-tier1000.tar.gz COMMIT.txt; do
  found=$(find "$KIT" -mindepth 2 -name "$f" | head -1)
  if [ -n "$found" ]; then mv "$found" "$KIT/$f"; fi
done
mkdir -p "$REPO/worker/target" "$REPO/bench-client/target"
cp "$KIT/worker.jar" "$REPO/worker/target/worker.jar"
cp "$KIT/bench-client.jar" "$REPO/bench-client/target/bench-client.jar"
sha256sum "$REPO/worker/target/worker.jar" "$REPO/bench-client/target/bench-client.jar"

# 7. hosts.json (same content and order on every PC) and an environment file for every terminal.
step "hosts.json and ~/s3env.sh"
python3 - "${ADDRS[@]}" >"$HOME/hosts.json" <<'EOF'
import json, sys
print(json.dumps({f"lab-pc-{ip.rsplit('.', 1)[1]}": ip for ip in sys.argv[1:]}))
EOF
cat "$HOME/hosts.json"
cat >"$HOME/s3env.sh" <<EOF
# source ~/s3env.sh in every new terminal (written by scripts/lab-setup.sh)
cd "$REPO"
export JAVA_HOME="$JDK"
export PATH="$JDK/bin:$BIN:\$PATH"
export CRAWL_SOURCE_URL=http://$GATEWAY_IP:8081
export NODE=$NODE IP=$MY_IP GW=$GATEWAY_IP
EOF
echo "source ~/s3env.sh -> NODE=$NODE IP=$MY_IP GW=$GATEWAY_IP"

# 8. Gateway PC: corpus mirror content, and serve ~/labkit to the other PCs.
if [ "$ROLE" = gateway ]; then
  step "corpus mirror"
  if [ -f "$KIT/corpus-tier1000.tar.gz" ] && [ -z "$(ls -A "$HOME/mirror" 2>/dev/null)" ]; then
    mkdir -p "$HOME/mirror"
    tar -xzf "$KIT/corpus-tier1000.tar.gz" -C "$HOME/mirror"
  fi
  mkdir -p "$HOME/mirror"
  (cd "$REPO" && MIRROR_ROOT="$HOME/mirror" bash scripts/mirror.sh verify-corpus 1000) \
    || echo "WARNING: corpus incomplete: put corpus-tier1000.tar.gz in LABKIT and run again"
  echo
  echo "Serve the jars to the other PCs (leave it running until every PC has finished):"
  echo "  cd ~/labkit && python3 -m http.server 8090"
fi

step "check"
pgrep -a java || true
echo "done: $NODE. Next: source ~/s3env.sh"
