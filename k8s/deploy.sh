#!/usr/bin/env bash

set -euo pipefail

if (( $# != 1 )) || [[ -z "${1:-}" ]]; then
    printf 'Usage: %s <new-image-tag-or-digest>\n' "$0" >&2
    exit 2
fi
if ! command -v kubectl >/dev/null 2>&1; then
    printf 'kubectl is required and must use the intended cluster/context.\n' >&2
    exit 1
fi

script_directory="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
image_reference="$1"
namespace='taiyi-mqtt'

require_secret_keys() {
    local secret_name="$1"
    shift
    local available_keys required_key
    if ! available_keys="$(kubectl -n "$namespace" get secret "$secret_name" \
        -o 'go-template={{range $key, $value := .data}}{{if $value}}{{$key}}{{"\n"}}{{end}}{{end}}')"; then
        printf 'Supply Secret %s/%s from protected files before deploying.\n' "$namespace" "$secret_name" >&2
        return 1
    fi
    for required_key in "$@"; do
        if ! [[ $'\n'"$available_keys"$'\n' == *$'\n'"$required_key"$'\n'* ]]; then
            printf 'Secret %s/%s requires a nonempty key: %s\n' "$namespace" "$secret_name" "$required_key" >&2
            return 1
        fi
    done
}

# KUBECONFIG and the active context remain the caller's responsibility.
kubectl apply -f "$script_directory/namespace.yaml"
require_secret_keys taiyi-secrets jwt-secret keystore-password truststore-password broker.p12 truststore.p12
require_secret_keys taiyi-ingress-tls tls.crt tls.key
require_secret_keys taiyi-upstream-ca ca.crt

kubectl apply -f "$script_directory/configmap.yaml"
# Publish discovery addresses before clustered brokers begin their startup barrier.
kubectl apply -f "$script_directory/service.yaml"
kubectl apply -f "$script_directory/ingress.yaml"
kubectl set image --local -f "$script_directory/deployment.yaml" \
    taiyi-mqtt-broker="$image_reference" -o yaml | kubectl apply -f -
kubectl apply -f "$script_directory/hpa.yaml"
kubectl -n "$namespace" rollout status deployment/taiyi-mqtt-broker --timeout=300s

printf 'Broker rollout ready; Ingress resources applied.\n'
printf 'Verify DNS, frontend TLS, upstream trust, and actual /api and /mqtt routing before using the ingress.\n'
