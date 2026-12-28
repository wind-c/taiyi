#!/usr/bin/env bash

set -euo pipefail

if (( $# > 1 )); then
    printf 'Usage: %s [image:tag]\n' "$0" >&2
    exit 2
fi

script_directory="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repository_root="$(cd -- "$script_directory/.." && pwd)"
image_tag="${1:-taiyi-mqtt-broker:local}"

cd -- "$repository_root"
printf 'Building the current shadowJar...\n'
bash ./gradlew shadowJar

printf 'Building %s with the repository Dockerfile...\n' "$image_tag"
docker build --file "$repository_root/Dockerfile" --tag "$image_tag" "$repository_root"

printf '\nBuilt %s. Images default to strict production configuration.\n' "$image_tag"
printf 'Production requires mounted configuration and TLS/Secret material.\n'
printf 'The three-node Compose example explicitly selects development and uses taiyi-mqtt-broker:local.\n'
printf 'To build and run that development example from any directory:\n'
printf '  docker compose -f "%s/docker/docker-compose.yml" up --build -d\n' "$repository_root"
