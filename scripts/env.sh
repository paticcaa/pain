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
oni = next(i["endpoint"] for i in cluster["instances"] if i["role"] == "oni")
print(cluster["endpoint"], oni)
') || return 1
    read -r PAIN_YAMA_ADDRESS PAIN_ONI_ADDRESS <<< "$pain_endpoints"
    unset pain_endpoints pain_pctl
else
    pain_ip=$(hostname -I | awk '{print $1}')
    PAIN_YAMA_ADDRESS="$pain_ip:8201"
    PAIN_ONI_ADDRESS="$pain_ip:8101"
    unset pain_ip
fi

echo "PAIN_YAMA_ADDRESS: $PAIN_YAMA_ADDRESS"
echo "PAIN_ONI_ADDRESS: $PAIN_ONI_ADDRESS"

export PAIN_YAMA_ADDRESS PAIN_ONI_ADDRESS
