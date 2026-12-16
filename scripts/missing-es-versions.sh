#!/usr/bin/env bash
# Print, as a JSON array, the Elasticsearch releases (>= minEsVersion, <= maxEsVersion if set) that the GitHub release
# for the current pluginVersion has no zip for yet. Needs gh, authenticated.
set -euo pipefail
cd "$(dirname "$0")/.."
prop() { sed -n "s/^$1=//p" plugin/gradle.properties; }
PLUGIN_VERSION=$(prop pluginVersion)
MIN=$(prop minEsVersion)
MAX=$(prop maxEsVersion)

released=$(gh api --paginate 'repos/elastic/elasticsearch/releases?per_page=100' \
  --jq '.[] | select(.prerelease | not) | .tag_name' | sed -n 's/^v\([0-9]*\.[0-9]*\.[0-9]*\)$/\1/p')
# already published, e.g. esql-datasource-splunk-0.2.4-es9.5.4.zip → 9.5.4
built=$(gh release view "v${PLUGIN_VERSION}" --json assets --jq '.assets[].name' 2>/dev/null \
  | sed -n "s/^esql-datasource-splunk-${PLUGIN_VERSION}-es\(.*\)\.zip$/\1/p" || true)

for v in $released; do
  # keep v >= MIN
  [ "$(printf '%s\n%s\n' "$MIN" "$v" | sort -V | head -1)" = "$MIN" ] || continue
  # and v <= MAX, when set
  [ -z "$MAX" ] || [ "$(printf '%s\n%s\n' "$v" "$MAX" | sort -V | tail -1)" = "$MAX" ] || continue
  grep -qxF "$v" <<<"$built" || echo "$v"
done | sort -V | jq -Rnc '[inputs]'
