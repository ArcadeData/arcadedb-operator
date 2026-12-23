#!/usr/bin/env bash
#
# Copyright 2026 Arcade Data Ltd.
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
#
# Publishes a snapshot of the operator image for amd64 and arm64, with three tags: latest, <appVersion of the chart>-SNAPSHOT,
# and main-<commit>, which stays the same image: a commit that was published before is not built again, and the other two tags
# are only set to it.
#
# Needs a buildx builder for more than one platform, a login to the registry, and a repository that exists: Docker Hub answers
# for a missing one as it does for a login without rights.
#
# IMAGE      the repository to push to, arcadedata/arcadedb-operator by default
# PLATFORMS  linux/amd64,linux/arm64 by default
set -euo pipefail

cd "$(dirname "$0")/.."

image="${IMAGE:-arcadedata/arcadedb-operator}"
platforms="${PLATFORMS:-linux/amd64,linux/arm64}"
commit="$(git rev-parse HEAD)"
version="$(sed -n 's/^appVersion: *"\{0,1\}\([^"]*\)"\{0,1\} *$/\1/p' charts/arcadedb-operator/Chart.yaml)"
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "unexpected appVersion \"$version\" in Chart.yaml" >&2
  exit 1
fi

fixed="$image:main-${commit:0:7}"
if found="$(docker buildx imagetools inspect "$fixed" 2>&1)"; then
  echo "$fixed is published already"
elif [[ "$found" != *": not found"* ]]; then
  # Not known whether it is published: a build could replace the image of a tag that never changes.
  echo "cannot look up $fixed: $found" >&2
  exit 1
else
  docker buildx build --push --platform "$platforms" --tag "$fixed" \
    --label "org.opencontainers.image.source=https://github.com/ArcadeData/arcadedb-operator" \
    --label "org.opencontainers.image.revision=$commit" \
    --label "org.opencontainers.image.version=$version-SNAPSHOT" \
    .
fi
docker buildx imagetools create --tag "$image:latest" --tag "$image:$version-SNAPSHOT" "$fixed"
echo "Published $fixed, also as latest and $version-SNAPSHOT"
