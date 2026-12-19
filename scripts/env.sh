#!/bin/bash

if [[ -n "${PCTL_CLUSTER:-}" ]]; then
    pain_pctl="${PCTL_BIN:-$(dirname "${BASH_SOURCE[0]}")/../output/bin/pctl}"
    pain_endpoints=$("$pain_pctl" --json cluster show "$PCTL_CLUSTER" | python3 -c '
import json, sys
result = json.load(sys.stdin)
if not result["ok"]:
    sys.exit(result["error"]["message"])
cluster = result["data"]
if cluster["state"] != "running":
    sys.exit("Cluster is not ready: " + cluster["state"])
def addresses(role):
    return [i["endpoint"] for i in cluster["instances"] if i["role"] == role]
print(cluster["host"], cluster["endpoint"], ",".join(addresses("deva")), addresses("manusya")[0])
') || return 1
    read -r PAIN_IP PAIN_ASURA_ADDRESS PAIN_DEVA_ADDRESS PAIN_MANUSYA_ADDRESS <<< "$pain_endpoints"
    unset pain_endpoints pain_pctl
else
    PAIN_IP=$(hostname -I | awk '{print $1}')
    PAIN_ASURA_ADDRESS="$PAIN_IP:8201"
    PAIN_DEVA_ADDRESS="$PAIN_IP:8001,$PAIN_IP:8002,$PAIN_IP:8003"
    PAIN_MANUSYA_ADDRESS="$PAIN_IP:8101"
fi

echo "PAIN_IP: $PAIN_IP"
echo "PAIN_ASURA_ADDRESS: $PAIN_ASURA_ADDRESS"
echo "PAIN_DEVA_ADDRESS: $PAIN_DEVA_ADDRESS"
echo "PAIN_MANUSYA_ADDRESS: $PAIN_MANUSYA_ADDRESS"

export PAIN_IP
export PAIN_ASURA_ADDRESS
export PAIN_DEVA_ADDRESS
export PAIN_MANUSYA_ADDRESS
