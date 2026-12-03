#!/usr/bin/env bash
# Create the three Secrets the CityFlow pods need, in Cloud Shell, as the Driver (R3: credentials from Secrets).
# Run from ~/terraform-scaffold after `kubectl apply -f k8s/00-config.yaml`. Nothing secret is written to disk or Git.
#   oci-api      /etc/oci/config + key.pem for Object Storage (from terraform.tfvars and ~/.oci/oci_api_key.pem)
#   kafka-auth   KAFKA_PASS = your auth token (typed, not echoed)
#   ocir-secret  image pull secret for ord.ocir.io (same auth token)
set -euo pipefail

NS=cityflow
OCIR_USER="${OCIR_USER:-axfjmzzptl5d/eshan.shah@vanderbilt.edu}"
TFVARS="${TFVARS:-$HOME/terraform-scaffold/terraform.tfvars}"

val() { sed -n "s/^$1 *= *\"\(.*\)\"/\1/p" "$TFVARS"; }

conf="$(mktemp)"
trap 'rm -f "$conf"' EXIT
printf '[DEFAULT]\nuser=%s\nfingerprint=%s\ntenancy=%s\nregion=%s\nkey_file=/etc/oci/key.pem\n' \
  "$(val user_ocid)" "$(val fingerprint)" "$(val tenancy_ocid)" "$(val region)" > "$conf"
kubectl -n "$NS" create secret generic oci-api \
  --from-file=config="$conf" --from-file=key.pem="$HOME/.oci/oci_api_key.pem" \
  --dry-run=client -o yaml | kubectl apply -f -

read -r -s -p "Auth token: " T; echo
kubectl -n "$NS" create secret generic kafka-auth --from-literal=KAFKA_PASS="$T" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$NS" create secret docker-registry ocir-secret --docker-server=ord.ocir.io \
  --docker-username="$OCIR_USER" --docker-password="$T" \
  --dry-run=client -o yaml | kubectl apply -f -
unset T
kubectl -n "$NS" get secrets
