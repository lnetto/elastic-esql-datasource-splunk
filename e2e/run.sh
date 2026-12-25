#!/usr/bin/env bash
# End-to-end test: the plugin in a real Elasticsearch, for every supported version, reading buckets a real Splunk wrote.
#   e2e/run.sh                 every release from minEsVersion on, with the published zips
#   e2e/run.sh --local 9.6.0   one version, built from this checkout
# Splunk (splunk/splunk) indexes generated events over HEC into SmartStore indexes on an S3 server (SeaweedFS), one per
# journal compression (gzip, zstd, lz4), and into a classic index on a volume Elasticsearch mounts read-only. Each
# version then gets the data source and datasets the README describes, and its answers are checked against Splunk's own
# search results. Needs Docker, jq, python3 and gh (gh only without --local).
ZIP_PREFIX=esql-datasource-splunk
source "$(dirname "$0")/lib.sh"

SPLUNK_PASSWORD=e2e-splunk-pw1
export SPLUNK_PASSWORD
HEC_TOKEN=6b0e4c43-2f37-4b8e-9d6a-1e2e5e2e0001
# test-only credentials of the S3 server (e2e/seaweedfs/s3.json)
S3_ACCESS=e2eaccesskey
S3_SECRET=e2esecretkey0123456789
SS_INDEXES=(e2e_gzip e2e_zstd e2e_lz4)   # SmartStore, one per journalCompression
FS_INDEX=e2e_fs                          # classic index on the shared volume
BATCHES=(A B C)                          # one bucket each: rolled after every batch
DAY=86400

# --- Splunk -------------------------------------------------------------------------------------

sp() {  # sp <path> [curl args...]: Splunk management API as admin
  curl -sk -u "admin:$SPLUNK_PASSWORD" "$SPLUNK_MGMT$1" -d output_mode=json "${@:2}"
}
spl() {  # spl <search>: the results of a Splunk search, one JSON object per line
  curl -sk -u "admin:$SPLUNK_PASSWORD" "$SPLUNK_MGMT/services/search/v2/jobs/export" -d output_mode=json \
    --data-urlencode "search=$1" | jq -c 'select(.result) | .result'
}
spl_count() { spl "$1 | stats count" | jq -r '.count'; }
spl_dist() {  # spl_dist <search> <field>: "value=count,..." sorted by value
  spl "$1 | stats count by $2" | jq -r --arg f "$2" '"\(.[$f])=\(.count)"' | LC_ALL=C sort | paste -sd, -
}
iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%S.%3NZ; }

filer() { echo "http://127.0.0.1:$(compose port s3 8888 | cut -d: -f2)"; }
s3_count() {  # s3_count <prefix> <file name>: objects with that name under the prefix of the smartstore bucket
  python3 -I - "$(filer)" "$1" "$2" <<'EOF'
import json, sys, urllib.request
base, prefix, name = sys.argv[1:4]
def walk(path):
    req = urllib.request.Request(f"{base}{path}?limit=10000", headers={"Accept": "application/json"})
    try:
        d = json.load(urllib.request.urlopen(req))
    except Exception:
        return 0
    n = 0
    for e in d.get("Entries") or []:
        if e["Mode"] & (1 << 31):
            n += walk(e["FullPath"] + "/")
        elif e["FullPath"].rsplit("/", 1)[-1] == name:
            n += 1
    return n
print(walk(f"/buckets/smartstore/{prefix}/"))
EOF
}

backends_up() {
  log "  S3 server (SeaweedFS) and Splunk"
  compose up -d s3 splunk >/dev/null 2>&1 || compose up -d s3 splunk
  local i
  for i in $(seq 1 60); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$(filer)/buckets/smartstore/")" = 201 ] && break
    sleep 2
  done
  SPLUNK_MGMT="https://127.0.0.1:$(compose port splunk 8089 | cut -d: -f2)"
  SPLUNK_HEC="https://127.0.0.1:$(compose port splunk 8088 | cut -d: -f2)"
  for i in $(seq 1 180); do
    compose exec -T splunk /sbin/checkstate.sh >/dev/null 2>&1 \
      && [ "$(curl -sk -o /dev/null -w '%{http_code}' -u "admin:$SPLUNK_PASSWORD" "$SPLUNK_MGMT/services/server/info")" = 200 ] && break
    [ "$i" = 180 ] && { echo "Splunk did not come up" >&2; compose logs --tail 40 splunk >&2; return 1; }
    sleep 5
  done
  log "  Splunk is up; indexing"
  local all="${SS_INDEXES[*]} $FS_INDEX"
  sp /servicesNS/nobody/splunk_httpinput/data/inputs/http -d name=e2e -d token="$HEC_TOKEN" -d index=e2e_gzip \
    -d indexes="${all// /,}" >/dev/null
  sp /servicesNS/nobody/splunk_httpinput/data/inputs/http/http -d disabled=0 >/dev/null
  sleep 2

  # three batches, 30 days apart, each rolled into its own warm bucket (SmartStore uploads it on roll)
  BASE=$(( $(date +%s) / DAY * DAY - 90 * DAY ))
  local b=0 batch idx want=0 n
  for batch in "${BATCHES[@]}"; do
    n=$((40 + b * 15))
    for idx in $all; do
      python3 -I "$E2E_DIR/events.py" "$idx" "$batch" $((BASE + b * 30 * DAY)) "$n" \
        | curl -sk "$SPLUNK_HEC/services/collector/event" -H "Authorization: Splunk $HEC_TOKEN" --data-binary @- \
        | grep -q '"code":0' || { echo "HEC refused batch $batch for $idx" >&2; return 1; }
    done
    want=$((want + n))
    for idx in $all; do
      for i in $(seq 1 60); do
        [ "$(spl "| tstats count where index=$idx" | jq -r .count)" = "$want" ] && break
        [ "$i" = 60 ] && { echo "$idx never reached $want events" >&2; return 1; }
        sleep 2
      done
      sp "/services/data/indexes/$idx/roll-hot-buckets" -X POST >/dev/null
    done
    b=$((b + 1))
  done
  EVENTS_PER_INDEX=$want
  log "  waiting for SmartStore uploads"
  for idx in "${SS_INDEXES[@]}"; do
    for i in $(seq 1 90); do
      [ "$(s3_count "volume/$idx" receipt.json)" = "${#BATCHES[@]}" ] && break
      [ "$i" = 90 ] && { echo "$idx: SmartStore never uploaded ${#BATCHES[@]} buckets" >&2; return 1; }
      sleep 2
    done
  done
  # Splunk owns the shared volume (mode 700); Elasticsearch reads it as uid 1000, as the README says to arrange
  compose exec -T -u root splunk chmod -R a+rX /splunkfs

  # a bucket whose journal doesn't decode, from long before the real ones: only a query that skips it can succeed
  local fake="fixtures/e2e_corrupt/db/aa/bb/9~FAKE"
  printf 'this is not a splunk journal' \
    | curl -s -X PUT --data-binary @- "$(filer)/buckets/smartstore/$fake/guidSplunk-FAKE/rawdata/journal.zst" >/dev/null
  printf '{"objects":[{"name":"./guidSplunk-FAKE/rawdata/journal.zst","size":28}],"manifest":{"id":"e2e_corrupt~9~FAKE","path":"db_1600000100_1600000000_9_FAKE"}}' \
    | curl -s -X PUT --data-binary @- "$(filer)/buckets/smartstore/$fake/receipt.json" >/dev/null
  # ... a real bucket next to one like it on the shared volume
  compose exec -T -u root splunk sh -c 'set -e; d=/splunkfs/fixtures/e2e_corrupt/db; mkdir -p $d
    cp -r "$(ls -d /splunkfs/e2e_fs/db/db_* | sort | head -1)" $d/
    mkdir -p $d/db_1600000100_1600000000_9/rawdata
    printf "this is not a splunk journal" > $d/db_1600000100_1600000000_9/rawdata/journal.zst
    chmod -R a+rX /splunkfs'
  FIRST_FS_BUCKET_EVENTS=40

  # what Splunk says, to hold every version to
  T_B=$((BASE + 30 * DAY))   # the second batch's start
  declare -gA SPL_COUNT SPL_HOSTS SPL_SOURCES SPL_STYPES SPL_USERS SPL_MIN SPL_MAX SPL_SEQ SPL_LABELS SPL_SINCE_B SPL_BEFORE_B SPL_BUCKETS
  for idx in $all; do
    local s="search index=$idx earliest=0 latest=+10y"
    SPL_COUNT[$idx]=$(spl_count "$s")
    SPL_HOSTS[$idx]=$(spl_dist "$s" host)
    SPL_SOURCES[$idx]=$(spl_dist "$s" source)
    SPL_STYPES[$idx]=$(spl_dist "$s" sourcetype)
    SPL_USERS[$idx]=$(spl_dist "$s" user)
    # JSON events get seq a second time from search-time extraction of _raw: sum the indexed value only
    local r; r=$(spl "$s | eval s = tonumber(mvindex(seq, 0)) | stats min(_time) as mn, max(_time) as mx, sum(s) as seq")
    SPL_MIN[$idx]=$(iso "$(jq -r .mn <<<"$r")")
    SPL_MAX[$idx]=$(iso "$(jq -r .mx <<<"$r")")
    SPL_SEQ[$idx]=$(jq -r '.seq | tonumber' <<<"$r")
    SPL_LABELS[$idx]=$(spl_count "$s labels=* | where mvcount(labels)=2")
    SPL_SINCE_B[$idx]=$(spl_count "search index=$idx earliest=$T_B latest=+10y")
    SPL_BEFORE_B[$idx]=$(spl_count "search index=$idx earliest=0 latest=$T_B")
    SPL_BUCKETS[$idx]=$(spl "| dbinspect index=$idx | stats count" | jq -r .count)
  done
  SPL_EVENT=$(spl 'search index=e2e_lz4 earliest=0 latest=+10y seq=7 "B event 7" | eval t=_time | table _raw host source sourcetype t')
  SPL_ALL_SS=$(( SPL_COUNT[e2e_gzip] + SPL_COUNT[e2e_zstd] + SPL_COUNT[e2e_lz4] ))
  log "  Splunk: $EVENTS_PER_INDEX events in ${#BATCHES[@]} buckets per index; ${SPL_COUNT[*]}"
}

# --- the checks -----------------------------------------------------------------------------------

q() { esql "$1"; }
val() { local r; r=$(q "$1"); printf '%s' "$(col "$2" <<<"$r" | paste -sd, -)$(err <<<"$r")"; }
dist() {  # dist <dataset> <column> [where]: "value=count,..." sorted by value, like spl_dist
  local r; r=$(q "FROM $1 ${3:+| WHERE $3} | STATS n = COUNT(*) BY v = $2 | KEEP v, n")
  jq -r 'if .error then "error: \(.error.reason)" else .values[] | "\(.[0])=\(.[1])" end' <<<"$r" | LC_ALL=C sort | paste -sd, -
}
put() { es PUT "$1" "$2" | jq -r '.acknowledged // (.error.reason // .)'; }

test_version() {
  es_up || return 1
  check "plugin installed" "$ZIP_PREFIX" "$(es GET '/_cat/plugins?h=component' | sort -u | grep -x "$ZIP_PREFIX" || true)"

  # README "Security": a plain http endpoint, as the S3 server here is, is refused until the cluster setting allows it
  check "http endpoint refused by default" "~plain http.*esql\\.datasource\\.splunk\\.allow_insecure_http" \
    "$(put /_query/data_source/splunk '{ "type": "splunk", "settings": { "endpoint": "http://s3:8333" } }')"
  check "allow_insecure_http set" "true" "$(put /_cluster/settings '{ "persistent": { "esql.datasource.splunk.allow_insecure_http": true } }')"

  # README "Connect your buckets": endpoint on the data source, credentials on the datasets, resources end in /**
  check "create data source" "true" "$(put /_query/data_source/splunk '{ "type": "splunk", "settings": { "endpoint": "http://s3:8333" } }')"
  local creds="\"access_key\": \"$S3_ACCESS\", \"secret_key\": \"$S3_SECRET\""
  local idx name
  for idx in "${SS_INDEXES[@]}"; do
    check "dataset $idx" "true" "$(put "/_query/dataset/$idx" "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/$idx/**\", \"settings\": { $creds } }")"
  done
  check "dataset smartstore (whole volume)" "true" "$(put /_query/dataset/smartstore "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/**\", \"settings\": { $creds } }")"
  check "dataset $FS_INDEX (splunkfs)" "true" "$(put "/_query/dataset/$FS_INDEX" "{ \"data_source\": \"splunk\", \"resource\": \"splunkfs:///mnt/splunk/$FS_INDEX/**\" }")"
  check "dataset settings stored" "splunk splunks3://smartstore/volume/e2e_gzip" \
    "$(es GET /_query/dataset/e2e_gzip | jq -r '.datasets[0].settings | "\(.format) \(.bucket_root)"')"

  # the same events as Splunk, column by column
  for idx in "${SS_INDEXES[@]}" "$FS_INDEX"; do
    check "$idx: event count" "${SPL_COUNT[$idx]}" "$(val "FROM $idx | STATS n = COUNT(*)" n)"
    check "$idx: buckets" "${SPL_BUCKETS[$idx]}" "$(val "FROM $idx | STATS n = COUNT_DISTINCT(splunk.bucket)" n)"
    check "$idx: splunk.index" "$idx=${SPL_COUNT[$idx]}" "$(dist "$idx" splunk.index)"
    check "$idx: host.name" "${SPL_HOSTS[$idx]}" "$(dist "$idx" host.name)"
    check "$idx: splunk.host" "${SPL_HOSTS[$idx]}" "$(dist "$idx" splunk.host)"
    check "$idx: splunk.source" "${SPL_SOURCES[$idx]}" "$(dist "$idx" splunk.source)"
    check "$idx: splunk.sourcetype" "${SPL_STYPES[$idx]}" "$(dist "$idx" splunk.sourcetype)"
    check "$idx: indexed field user" "${SPL_USERS[$idx]}" "$(dist "$idx" splunk.fields.user)"
    check "$idx: indexed field seq (sum)" "${SPL_SEQ[$idx]}" "$(val "FROM $idx | STATS s = SUM(TO_LONG(splunk.fields.seq))" s)"
    check "$idx: multi-valued field labels" "${SPL_LABELS[$idx]}" "$(val "FROM $idx | WHERE MV_COUNT(splunk.fields.labels) == 2 | STATS n = COUNT(*)" n)"
    check "$idx: first @timestamp" "${SPL_MIN[$idx]}" "$(val "FROM $idx | STATS t = MIN(@timestamp)" t)"
    check "$idx: last @timestamp" "${SPL_MAX[$idx]}" "$(val "FROM $idx | STATS t = MAX(@timestamp)" t)"
    check "$idx: @timestamp is splunk.time" "0" "$(val "FROM $idx | WHERE @timestamp != splunk.time | STATS n = COUNT(*)" n)"
    check "$idx: log.file.path only for file sources" "/var/log/app/app.log" "$(val "FROM $idx | STATS n = COUNT(*) BY log.file.path | WHERE log.file.path IS NOT NULL | KEEP log.file.path" log.file.path)"
    # time filters: the same counts as Splunk's earliest/latest
    check "$idx: WHERE @timestamp >= batch B" "${SPL_SINCE_B[$idx]}" "$(val "FROM $idx | WHERE @timestamp >= \"$(iso "$T_B")\" | STATS n = COUNT(*)" n)"
    check "$idx: WHERE splunk.time < batch B" "${SPL_BEFORE_B[$idx]}" "$(val "FROM $idx | WHERE splunk.time < \"$(iso "$T_B")\" | STATS n = COUNT(*)" n)"
  done

  # one event, every column
  local want got
  want=$(jq -r '[._raw, .host, .source, .sourcetype, (.t | tonumber | . * 1000 | round | tostring)] | join("|")' <<<"$SPL_EVENT")
  got=$(q 'FROM e2e_lz4 | WHERE splunk.fields.seq == "7" AND message LIKE "B event 7*" | EVAL t = TO_STRING(TO_LONG(@timestamp)) | KEEP message, host.name, splunk.source, splunk.sourcetype, t' \
    | jq -r 'if .error then .error.reason else .values[] | join("|") end')
  check "one event: _raw, host, source, sourcetype, _time" "$want" "$got"

  # the whole volume: every index, the right index names
  check "smartstore: all indexes" "e2e_gzip=${SPL_COUNT[e2e_gzip]},e2e_lz4=${SPL_COUNT[e2e_lz4]},e2e_zstd=${SPL_COUNT[e2e_zstd]}" "$(dist smartstore splunk.index)"
  check "smartstore: WHERE splunk.index" "${SPL_COUNT[e2e_zstd]}" "$(val 'FROM smartstore | WHERE splunk.index == "e2e_zstd" | STATS n = COUNT(*)' n)"
  check "smartstore: index and time filters" "${SPL_SINCE_B[e2e_lz4]}" "$(val "FROM smartstore | WHERE splunk.index == \"e2e_lz4\" AND @timestamp >= \"$(iso "$T_B")\" | STATS n = COUNT(*)" n)"

  # dataset settings
  check "dataset with earliest/latest" "true" "$(put /_query/dataset/e2e_zstd_b "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/e2e_zstd/**\", \"settings\": { $creds, \"earliest\": \"$(iso "$T_B")\", \"latest\": $((T_B + 30 * DAY - 1)) } }")"
  check "earliest/latest: batch B's events" "55" "$(val 'FROM e2e_zstd_b | STATS n = COUNT(*)' n)"
  check "earliest/latest: one bucket" "1" "$(val 'FROM e2e_zstd_b | STATS n = COUNT_DISTINCT(splunk.bucket)' n)"
  check "dataset with timestamp_field" "true" "$(put /_query/dataset/e2e_fs_indextime "{ \"data_source\": \"splunk\", \"resource\": \"splunkfs:///mnt/splunk/$FS_INDEX/**\", \"settings\": { \"timestamp_field\": \"splunk.index_time\" } }")"
  check "timestamp_field: @timestamp is splunk.index_time" "0" "$(val 'FROM e2e_fs_indextime | WHERE @timestamp != splunk.index_time | STATS n = COUNT(*)' n)"
  check "dataset with fields none" "true" "$(put /_query/dataset/e2e_fs_nofields "{ \"data_source\": \"splunk\", \"resource\": \"splunkfs:///mnt/splunk/$FS_INDEX/**\", \"settings\": { \"fields\": \"none\" } }")"
  check "fields none: no splunk.fields.*" "" "$(q 'FROM e2e_fs_nofields | LIMIT 1' | jq -r '[.columns[].name | select(startswith("splunk.fields."))] | join(",")')"

  # pruning: a bucket that doesn't decode is only skipped when its time range is outside the filter
  check "dataset with a corrupt bucket (S3)" "true" "$(put /_query/dataset/corrupt_s3 "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/fixtures/**\", \"settings\": { $creds } }")"
  check "dataset with a corrupt bucket (splunkfs)" "true" "$(put /_query/dataset/corrupt_fs '{ "data_source": "splunk", "resource": "splunkfs:///mnt/splunk/fixtures/**" }')"
  check "corrupt bucket read: clear error (S3)" "~does not decode" "$(err <<<"$(q 'FROM corrupt_s3 | STATS n = COUNT(*)')")"
  check "corrupt bucket read: clear error (splunkfs)" "~does not decode" "$(err <<<"$(q 'FROM corrupt_fs | STATS n = COUNT(*)')")"
  check "WHERE @timestamp skips it by receipt (S3)" "0" "$(val "FROM corrupt_s3 | WHERE @timestamp >= \"$(iso "$BASE")\" | STATS n = COUNT(*)" n)"
  check "WHERE @timestamp skips it by name (splunkfs)" "$FIRST_FS_BUCKET_EVENTS" "$(val "FROM corrupt_fs | WHERE @timestamp >= \"$(iso "$BASE")\" | STATS n = COUNT(*)" n)"
  check "WHERE splunk.time skips it (splunkfs)" "$FIRST_FS_BUCKET_EVENTS" "$(val "FROM corrupt_fs | WHERE splunk.time > \"2021-01-01T00:00:00Z\" | STATS n = COUNT(*)" n)"
  check "earliest skips it (splunkfs)" "true" "$(put /_query/dataset/corrupt_fs_recent "{ \"data_source\": \"splunk\", \"resource\": \"splunkfs:///mnt/splunk/fixtures/**\", \"settings\": { \"earliest\": \"$(iso "$BASE")\" } }")"
  check "earliest: rows of the good bucket" "$FIRST_FS_BUCKET_EVENTS" "$(val 'FROM corrupt_fs_recent | STATS n = COUNT(*)' n)"

  # empty and missing
  check "dataset for an empty index (splunkfs)" "true" "$(put /_query/dataset/e2e_fs_empty '{ "data_source": "splunk", "resource": "splunkfs:///mnt/splunk/e2e_fs_empty/**" }')"
  check "empty index (splunkfs): 0 rows" "0" "$(val 'FROM e2e_fs_empty | STATS n = COUNT(*)' n)"
  check "dataset for an empty SmartStore index" "true" "$(put /_query/dataset/e2e_empty "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/e2e_empty/**\", \"settings\": { $creds } }")"
  # SmartStore uploads nothing for an index without buckets: on S3 that is indistinguishable from a wrong prefix
  check "empty SmartStore index: no buckets error" "~No Splunk buckets .* found at \\[splunks3://smartstore/volume/e2e_empty\\]" "$(err <<<"$(q 'FROM e2e_empty | STATS n = COUNT(*)')")"
  check "dataset for a missing S3 path" "true" "$(put /_query/dataset/missing_s3 "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/no-such-volume/**\", \"settings\": { $creds } }")"
  check "missing S3 path: clear error" "~No Splunk buckets .* found at \\[splunks3://smartstore/no-such-volume\\]" "$(err <<<"$(q 'FROM missing_s3 | STATS n = COUNT(*)')")"
  check "dataset for a missing directory" "true" "$(put /_query/dataset/missing_fs '{ "data_source": "splunk", "resource": "splunkfs:///mnt/splunk/no-such-dir/**" }')"
  check "missing directory: clear error" "~bucket root \\[/mnt/splunk/no-such-dir\\] is not a directory" "$(err <<<"$(q 'FROM missing_fs | STATS n = COUNT(*)')")"
  check "dataset for a missing S3 bucket" "true" "$(put /_query/dataset/missing_bucket "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://no-such-bucket/volume/**\", \"settings\": { $creds } }")"
  check "missing S3 bucket: clear error" "~NoSuchBucket" "$(err <<<"$(q 'FROM missing_bucket | STATS n = COUNT(*)')")"

  # wrong credentials
  check "dataset with a wrong secret key" "true" "$(put /_query/dataset/bad_secret "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/e2e_gzip/**\", \"settings\": { \"access_key\": \"$S3_ACCESS\", \"secret_key\": \"wrong\" } }")"
  check "wrong secret key: clear error" "~HTTP 403: SignatureDoesNotMatch" "$(err <<<"$(q 'FROM bad_secret | STATS n = COUNT(*)')")"
  check "dataset with an unknown access key" "true" "$(put /_query/dataset/bad_key '{ "data_source": "splunk", "resource": "splunks3://smartstore/volume/e2e_gzip/**", "settings": { "access_key": "nobody", "secret_key": "wrong" } }')"
  check "unknown access key: clear error" "~HTTP 403: (InvalidAccessKeyId|AccessDenied)" "$(err <<<"$(q 'FROM bad_key | STATS n = COUNT(*)')")"

  # what the validator refuses (README "Upgrading from 0.2.x")
  check "0.2.x resource without /** refused" "~must end with /\\*\\*.*splunks3://smartstore/volume/\\*\\*" \
    "$(put /_query/dataset/old_style "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume\", \"settings\": { $creds } }")"
  check "another format refused" "~\\[format\\] of a splunk dataset is always \\[splunk\\]" \
    "$(put /_query/dataset/parquet "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/**\", \"settings\": { \"format\": \"parquet\" } }")"
  check "format auto accepted" "true" \
    "$(put /_query/dataset/auto "{ \"data_source\": \"splunk\", \"resource\": \"splunkfs:///mnt/splunk/$FS_INDEX/**\", \"settings\": { \"format\": \"auto\" } }")"
  check "format auto: rows" "${SPL_COUNT[$FS_INDEX]}" "$(val 'FROM auto | STATS n = COUNT(*)' n)"
  check "unknown setting refused" "~unknown dataset setting \\[bogus\\]" \
    "$(put /_query/dataset/bogus '{ "data_source": "splunk", "resource": "splunkfs:///mnt/splunk/x/**", "settings": { "bogus": "1" } }')"

  # README "Security": esql.datasource.splunk.allowed_endpoints. An endpoint outside it is refused when a dataset is
  # created and when one made earlier is read; splunkfs has no endpoint. Last, as it stops every S3 dataset reading.
  check "allowed_endpoints: not a host refused" "~esql\\.datasource\\.splunk\\.allowed_endpoints" \
    "$(put /_cluster/settings '{ "persistent": { "esql.datasource.splunk.allowed_endpoints": ["http://s3:8333"] } }')"
  check "allowed_endpoints set without the endpoint" "true" \
    "$(put /_cluster/settings '{ "persistent": { "esql.datasource.splunk.allowed_endpoints": ["*.amazonaws.com", "s3:9000"] } }')"
  check "endpoint outside allowed_endpoints: dataset refused" "~endpoint host \\[s3:8333\\] is not allowed .*allowed_endpoints" \
    "$(put /_query/dataset/not_allowed "{ \"data_source\": \"splunk\", \"resource\": \"splunks3://smartstore/volume/**\", \"settings\": { $creds } }")"
  check "endpoint outside allowed_endpoints: query refused" "~endpoint host \\[s3:8333\\] is not allowed .*allowed_endpoints" \
    "$(err <<<"$(q 'FROM e2e_gzip | STATS n = COUNT(*)')")"
  check "allowed_endpoints: splunkfs still reads" "${SPL_COUNT[$FS_INDEX]}" "$(val "FROM $FS_INDEX | STATS n = COUNT(*)" n)"
  check "allowed_endpoints set with the endpoint" "true" \
    "$(put /_cluster/settings '{ "persistent": { "esql.datasource.splunk.allowed_endpoints": ["*.amazonaws.com", "s3:8333"] } }')"
  check "endpoint in allowed_endpoints: rows" "${SPL_COUNT[e2e_gzip]}" "$(val 'FROM e2e_gzip | STATS n = COUNT(*)' n)"
  check "allow_insecure_http unset" "true" "$(put /_cluster/settings '{ "persistent": { "esql.datasource.splunk.allow_insecure_http": null } }')"
  check "http endpoint no longer allowed: query refused" "~plain http.*allow_insecure_http" "$(err <<<"$(q 'FROM e2e_gzip | STATS n = COUNT(*)')")"
}

main
