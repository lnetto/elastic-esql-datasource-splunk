# elastic-esql-datasource-splunk

An **ES|QL Data Federation** plugin for Elasticsearch that queries **Splunk buckets where they already are**: SmartStore remote volumes and frozen archives on Amazon S3, S3-compatible storage, or a shared filesystem such as NFS. There's no thawing, no re-indexing, and Splunk doesn't need to be running.

```esql
FROM splunk_archive
| WHERE splunk.sourcetype == "cisco:asa"
| STATS events = COUNT(*) BY host.name
```

The plugin reads each bucket's `rawdata/journal` (gzip, zstd or lz4) and decodes it on the fly into ES|QL columns. Those include `@timestamp`, `message` (`_raw`), `host.name`, `splunk.index`/`host`/`source`/`sourcetype`, and every Splunk indexed field as `splunk.fields.*`.

> **Status: experimental.** ES|QL Data Federation is itself experimental in Elasticsearch 9.5, and this plugin builds on its internal SPI. Each plugin zip works with exactly one Elasticsearch version. This is a community project, not an official Elastic product.

## Requirements

- **Elasticsearch 9.5.4 or later** (tested on 9.5.4 to 9.6.0), self-managed, Docker or Elastic Cloud Hosted. Serverless doesn't support plugins. For a version without a release zip, [build from source](#build-from-source).
- A license that includes ES|QL Data Federation (Enterprise, or a trial).
- Read access to the Splunk buckets from every Elasticsearch node, either:
  - in an S3 bucket (AWS or S3-compatible), or
  - on a filesystem mounted on every node under `path.repo`, such as an NFS share. This option is for self-managed and Docker only; see [Buckets on a shared filesystem](#buckets-on-a-shared-filesystem-nfs).

## Install

Download the plugin from [Releases](../../releases/latest). Each release has one zip per Elasticsearch version, such as `esql-datasource-splunk-0.4.0-es9.5.4.zip`; pick the one that matches your version exactly. Zips for new Elasticsearch releases are added by `scripts/release.sh`.

### Self-managed

On **every** node:

```bash
bin/elasticsearch-plugin install file:///path/to/esql-datasource-splunk-0.4.0-es9.5.4.zip
```

Then add to `elasticsearch.yml`:

```yaml
esql.federation.enabled: true
```

Restart the nodes. In `kibana.yml`, set `xpack.dataFederation.enabled: true` to turn on Kibana's Data Federation pages.

### Docker

```bash
docker build -f docker/Dockerfile -t elasticsearch-esql-splunk:9.5.4 .
```

Run the image with `-e esql.federation.enabled=true`. Bake the plugin into the image like this rather than installing it into a running container, which loses it when the container is recreated.

### Elastic Cloud Hosted

Your Cloud organization's subscription must allow custom plugins.

1. **Deployments → Extensions → Create extension**:
   - name `esql-datasource-splunk`, type **plugin**, version `9.5.4`;
   - upload the zip.
2. **Edit deployment**:
   - Elasticsearch → *Manage plugins and extensions* → enable `esql-datasource-splunk`.
   - Elasticsearch → *User settings*: `esql.federation.enabled: true`.
   - Kibana → *User settings*: `xpack.dataFederation.enabled: true`.
3. Save. This applies as a rolling restart, which takes a few minutes.

Keep the S3 bucket in the deployment's region. Elastic Cloud Hosted can't mount NFS or other filesystems on its nodes, so use `splunks3://` there.

## Connect your buckets

Run these in Kibana → Dev Tools. First create a **data source**, which holds shared settings. Kibana's Data Federation UI can't create one of type `splunk`, so use the API:

```
PUT /_query/data_source/splunk
{ "type": "splunk", "settings": { "region": "us-east-1" } }
```

Then add one or more **datasets**, each pointing at a bucket tree. A resource always ends in `/**`, meaning every bucket below that path:

```
# SmartStore remote volume: the whole volume, or one index (…/volume/firewall/**)
PUT /_query/dataset/splunk_smartstore
{ "data_source": "splunk",
  "resource": "splunks3://my-smartstore-bucket/volume/**",
  "settings": { "access_key": "…", "secret_key": "…" } }

# Frozen archive on S3
PUT /_query/dataset/splunk_frozen
{ "data_source": "splunk",
  "resource": "splunks3://my-archive-bucket/frozen/**",
  "settings": { "access_key": "…", "secret_key": "…" } }

# Frozen archive on a shared filesystem (NFS), self-managed or Docker only
PUT /_query/dataset/splunk_frozen_nfs
{ "data_source": "splunk",
  "resource": "splunkfs:///mnt/splunk-frozen/**" }
```

The plugin adds two settings of its own to each dataset: `format: splunk` and `bucket_root` (the resource without `/**`). `GET /_query/dataset/<name>` shows them; leave them as they are.

Now query them:

```
POST /_query?format=txt
{ "query": "FROM splunk_smartstore | STATS events = COUNT(*) BY splunk.index, splunk.sourcetype" }
```

Or open **Discover** in ES|QL mode and run `FROM splunk_smartstore | LIMIT 100`.

**Credentials:** put S3 credentials on the **dataset**, not the data source, because some Elasticsearch versions hand plugins data-source secrets still encrypted. Use a read-only IAM user scoped to the bucket: `GET /_query/dataset/<name>` shows the keys to anyone allowed to call it.

### Upgrading from 0.3.2?

- **A plain `http://` endpoint is refused** until you allow it: creating the data source or dataset fails, and existing datasets stop reading, with `endpoint [http://…] is plain http, which is refused unless the cluster setting [esql.datasource.splunk.allow_insecure_http] is true`. If your S3-compatible store (MinIO, SeaweedFS…) has no TLS, set it once for the cluster; it applies at once, without a restart:

  ```
  PUT /_cluster/settings
  { "persistent": { "esql.datasource.splunk.allow_insecure_http": true } }
  ```

  AWS and other `https://` endpoints are not affected. See [Security](#security).
- **A response body that stops arriving fails the query** after `read_timeout_ms` (60 seconds by default) with `S3 read of […] timed out: no data for 60000 ms (read_timeout_ms)`. Before, such a query waited for ever.
- An `endpoint` that isn't an `http://` or `https://` URL with a host is refused when the dataset is created, not only when it is read.

### Upgrading from 0.2.x?

0.3.0 reads datasets through Elasticsearch's file source instead of as a connector: from 9.5.6, Elasticsearch only reads `FROM <dataset>` that way ([elastic/elasticsearch#162545](https://github.com/elastic/elasticsearch/pull/162545)). Datasets created for 0.2.x no longer read: queries fail with `No handler found for source at path [splunks3://…]` (or `splunkfs://…`). Re-run each dataset's `PUT` with `/**` added to the end of its `resource`:

```
PUT /_query/dataset/splunk_smartstore
{ "data_source": "splunk",
  "resource": "splunks3://my-smartstore-bucket/volume/**",
  "settings": { "access_key": "…", "secret_key": "…" } }
```

Settings, columns and data source stay the same. What else changed:

- **Row order.** Without a `SORT`, rows came newest bucket first; they now come in no particular order. Add `| SORT @timestamp DESC` where order matters.
- **`format`.** A dataset's `format` can only be `splunk`, `auto` or empty; the plugin sets it to `splunk`.
- **An empty SmartStore index** fails with `No Splunk buckets (rawdata/journal*) found at [...]`, as a wrong path does: Splunk uploads nothing for an index without buckets, so on S3 the two look the same. An empty directory on `splunkfs://` still returns no rows.
- **Errors** come back as `external_client_exception`. On 9.6.0 and later they also carry a condition such as `access_denied`, `object_not_found` or `malformed_data`.
- **A bucket whose journal doesn't decode** fails the query that reads it with `Splunk journal [...] does not decode at offset N: ...`. Field sampling now skips it instead of failing every query, so a query whose time filter excludes that bucket still runs.

### Buckets on a shared filesystem (NFS)

`splunkfs:///<absolute path>` reads bucket trees from a directory on the Elasticsearch nodes. Use it for a `coldToFrozenDir` archive on NFS, or for a SmartStore tree copied down from S3. The plugin has no NFS client of its own: it reads ordinary files, so the share has to be mounted by the operating system.

- **Mount it on every node at the same path.** Discovery runs on the node that plans the query, and the buckets are then read on the data nodes. A node without the mount fails the query. A read-only mount is enough.
- **Put it under `path.repo`.** Elasticsearch only lets plugins read files below the directories listed in `path.repo`. Add the mount point, or a parent of it, to `elasticsearch.yml` on every node and restart:

  ```yaml
  path.repo: ["/mnt/splunk-frozen"]
  ```

  On Docker, bind-mount the share and set the same setting:

  ```bash
  docker run -v /mnt/splunk-frozen:/mnt/splunk-frozen:ro \
    -e path.repo=/mnt/splunk-frozen -e esql.federation.enabled=true \
    elasticsearch-esql-splunk:9.5.4
  ```

- **Make it readable by the `elasticsearch` user** (UID 1000 in the Docker image). Splunk's frozen files are usually owned by the `splunk` user, so check the NFS export's permissions or squash settings.
- **Not on Elastic Cloud Hosted**: you can't mount filesystems on Cloud nodes or change their `path.repo`. Use `splunks3://` there.

Typical errors:

- `Failed to list Splunk buckets at [splunkfs:///…]: bucket root […] is not a directory`: the path isn't mounted, or is mistyped, on the node that planned the query.
- `Failed to list Splunk buckets at [splunkfs:///…]: …` with a permission or entitlement message: the directory isn't readable by `elasticsearch`, or isn't under `path.repo`.
- An empty result: the directory is readable but no bucket under it has a journal.

The S3 settings (`region`, `endpoint`, `access_key` and so on) don't apply to `splunkfs://`; every other setting does.

**Adding datasets in Kibana's UI:** you can add datasets there once the data source exists. End the resource with `/**`, and set **format** to **auto** or leave it empty; other formats such as `parquet` or `csv` are refused.

On S3, typical errors are `No Splunk buckets (rawdata/journal*) found at [splunks3://…]` (nothing under that prefix: a typo, or an empty SmartStore index), `S3 GET […] returned HTTP 403: SignatureDoesNotMatch` or `InvalidAccessKeyId` (wrong credentials), and `HTTP 404: NoSuchBucket`. Only an S3 error's code and message are shown: when `endpoint` answers with anything else, the error is the status alone (`returned HTTP 403`). `endpoint […] is plain http…` and `endpoint host […] is not allowed…` come from the cluster's [security settings](#security).

## Settings

Each setting can go on the data source or on the dataset. A dataset setting wins.

| setting | meaning |
|---|---|
| `region` | S3 region. Default `us-east-1`. |
| `endpoint` | S3-compatible endpoint (MinIO, SeaweedFS…), an `https://` URL. Default: AWS, `https://s3.<region>.amazonaws.com`. `http://` and the hosts it may name are up to the cluster's [security settings](#security). |
| `path_style` | Path-style S3 URLs. Default `true` when `endpoint` is set. |
| `access_key`, `secret_key`, `session_token` | Static S3 credentials. Omit them for a public bucket. |
| `earliest`, `latest` | Epoch seconds or ISO-8601. Buckets outside the range are skipped, and so are events outside it. |
| `index` | Report this index name for every bucket. |
| `index_pattern` | Regex over the bucket's path; group 1 is the index name. Use it for frozen archives in custom directory trees. |
| `fields` | `auto` (default) discovers indexed fields by sampling buckets, up to 20,000 names. You can also give `none`, a list such as `user,src_ip`, or `auto,extra_field`. |
| `timestamp_field` | What fills `@timestamp`. Default `splunk.time` (Splunk's `_time`). Also accepts `splunk.index_time`, or an indexed field holding ISO-8601 or epoch values. |
| `connect_timeout_ms`, `request_timeout_ms` | S3 timeouts for connecting and for a response to begin. Defaults 5000 and 300000. `connect_timeout_ms` is kept between 100 and 120000. |
| `read_timeout_ms` | How long an S3 response may send nothing before the query fails. Default 60000, kept between 1000 and 600000. It is not a limit on the whole read: a large bucket may take as long as it needs while data keeps arriving. |

### Where the buckets can live

When a query plans, the plugin lists everything under the dataset's S3 prefix or `splunkfs` directory. Any directory that contains `rawdata/journal*`, SmartStore journal slices, or a loose `journal.gz`/`.zst`/`.lz4` counts as a bucket. Each bucket is then read as one file, `<bucket>/rawdata/journal.splunk` in Elasticsearch's terms, on whichever node the file source sends it to.

- **SmartStore:** the index name comes from the directory before `db/`. Duplicate uploads are resolved with `receipt.json`, which also gives the bucket's time range.
- **Frozen buckets:** buckets named `db_<newest>_<oldest>_<id>` also give each bucket's time range.
- **Replicated copies:** `rb_` copies of a `db_` bucket are read once.

A bucket whose time range is known is skipped without reading its journal when it is outside `earliest`/`latest`, or outside a `WHERE` on `splunk.time` or `@timestamp` (the latter while `timestamp_field` is the default). `WHERE splunk.index == "…"` skips other indexes' buckets the same way.

Example of `index_pattern` for an archive laid out as `<year>/<month>/<index>/<bucket>/`:

```
"settings": { "index_pattern": "^[^/]+/[^/]+/([^/]+)/" }
```

## Security

A dataset's `endpoint` makes Elasticsearch nodes send requests to it, signed with the dataset's credentials. Whoever may create data sources and datasets therefore chooses where the nodes connect. Two cluster settings limit that:

| cluster setting | meaning |
|---|---|
| `esql.datasource.splunk.allowed_endpoints` | The hosts an endpoint may name. Default: empty, any host. |
| `esql.datasource.splunk.allow_insecure_http` | Whether an `http://` endpoint is accepted. Default `false`: `https://` only. |

Both are dynamic. Set them with the cluster settings API, which is also the way on Elastic Cloud Hosted, or in `elasticsearch.yml` on every node:

```
PUT /_cluster/settings
{ "persistent": {
    "esql.datasource.splunk.allowed_endpoints": ["*.amazonaws.com", "minio.internal:9000"] } }
```

An entry of `allowed_endpoints` is one of:

- `s3.eu-west-1.amazonaws.com`: that host, on any port;
- `*.amazonaws.com`: every name below `amazonaws.com`, however many labels deep, but not `amazonaws.com` itself;
- either with a port, `minio.internal:9000` or `*.internal:9000`: that port only. An endpoint without a port is on 443 (`https`) or 80 (`http`).

A host can also be an IP address, an IPv6 one in brackets (`[::1]:9000`). Names compare without case. Nothing is resolved: a name and the address it resolves to are different hosts, so list endpoints the way datasets write them. An entry that is none of these (a URL, a path, a `*` elsewhere) is refused when the setting is changed.

What is matched is the host and port of `endpoint`. Without `endpoint`, that is AWS's `s3.<region>.amazonaws.com` on 443: once the list is not empty, AWS has to be in it too, as `*.amazonaws.com` or region by region. With `path_style: false` the request goes to `<bucket>.<endpoint host>`, which is allowed along with the endpoint's host.

An endpoint that is not allowed is refused when the data source or dataset is created, and again each time a dataset is read, before anything is sent: tightening the settings stops existing datasets too. `splunkfs://` datasets have no endpoint and are not affected (they are limited by `path.repo`).

Also:

- **Redirects are not followed.** An endpoint that answers with a redirect fails the query (`returned HTTP 301`); it can't send the node on to another host.
- **Only S3 errors are quoted.** From anything else an endpoint answers, an error shows the status alone.
- **A stalled endpoint doesn't hold a query open**: see `connect_timeout_ms`, `request_timeout_ms` and `read_timeout_ms` in [Settings](#settings).
- **Credentials** are stored with the dataset and shown by `GET /_query/dataset/<name>`: use a read-only key scoped to the bucket (see [Connect your buckets](#connect-your-buckets)). Over `http://` the data, and the request signatures made with the key, travel unencrypted.
- **What the buckets contain** is read within limits: see [Limitations](#limitations).

## Columns

| column | Splunk | notes |
|---|---|---|
| `@timestamp` | `_time` | Kibana's time field. Can be changed with `timestamp_field`. |
| `message` | `_raw` | The raw event. |
| `host.name` | `host` | |
| `log.file.path` | `source` | Only when the source is a file path; otherwise null. |
| `splunk.index`, `splunk.host`, `splunk.source`, `splunk.sourcetype` | same | |
| `splunk.time` | `_time` | Always the event time. |
| `splunk.index_time` | `_indextime` | |
| `splunk.bucket` | bucket id | |
| `splunk.fields.<name>` | indexed fields | Keyword. Multi-valued when Splunk repeats a key. |

`splunk.fields.*` holds what Splunk stored at index time:
- `INDEXED_EXTRACTIONS` (JSON/CSV) keys and `TRANSFORMS`/`WRITE_META` fields;
- Splunk's `date_*`, `punct` and `timestartpos`/`timeendpos`. `date_*` exist only for events whose timestamp Splunk parsed from the text.

Search-time extractions aren't stored in buckets, so parse `message` with `GROK` or `DISSECT`:

```esql
FROM splunk_smartstore
| WHERE splunk.sourcetype == "access_combined"
| GROK message "%{IP:client} %{NOTSPACE} %{NOTSPACE} \\[%{DATA}\\] \"%{WORD:method} %{NOTSPACE:path} %{DATA}\" %{INT:status}"
| STATS hits = COUNT(*) BY status
```

**Discover's time picker** isn't applied to external datasets on 9.5.4. Reference it in the query instead:

```esql
FROM splunk_smartstore | WHERE @timestamp >= ?_tstart AND @timestamp <= ?_tend
```

## Limitations

- Read-only; it reads the journal only. Events removed with Splunk's `| delete` still appear, and metrics indexes return nothing, because their data lives in tsidx files.
- Each dataset resource has to be a bucket tree ending in `/**`. A single bucket or journal can't be a dataset on its own; point at its parent directory, and use `earliest`/`latest` or `index_pattern` to narrow it down.
- Whoever can write to the bucket tree chooses what the plugin reads, so it reads within limits, all far above what Splunk writes. A journal beyond one fails with `does not decode`: an event over 256 MiB or with more than 1,000,000 indexed fields, a host, source, sourcetype or field string over 1 MiB, or more than 4,000,000 such strings (256 MiB) in one bucket. Sampling for `fields: auto` skips a field name over 1,024 bytes and stops at 20,000 names (4 MiB); name others in `fields`. A `receipt.json` over 1 MiB is ignored, as a missing one is. An S3 listing fails after 50 million objects.
- Frozen buckets that a custom coldToFrozenScript packed into .tar, .tar.gz or .zip files are skipped. Splunk's default frozen format (a plain bucket directory) and its compressed journals (gzip, zstd, lz4) are fully supported.

## Build from source

You only need Docker. The script pulls the matching Elasticsearch image to compile against, and builds and unit-tests in a JDK 21 Gradle container:

```bash
./build-plugin.sh                       # Elasticsearch 9.5.4 → dist/
ES_VERSION=9.6.0 ./build-plugin.sh      # another version
```

### End-to-end tests

[`e2e/run.sh`](e2e/run.sh) tests the plugin in a real Elasticsearch against buckets a real Splunk wrote. It starts Splunk Enterprise (`splunk/splunk`), which indexes generated events into SmartStore indexes on a local S3 server (SeaweedFS), one per journal compression (gzip, zstd, lz4), and into a classic index on a volume Elasticsearch mounts read-only for `splunkfs://`. For each Elasticsearch version it then creates the data source and datasets as above and checks counts, columns, indexed fields, time filters and bucket skipping against Splunk's own search results, plus the errors for empty, missing and corrupt buckets and wrong credentials, and that the [security settings](#security) refuse a plain `http://` endpoint (which the local S3 server is, so the test then allows it) and one outside `allowed_endpoints`.

```bash
e2e/run.sh --local 9.5.4 9.6.0          # zips built from this checkout
e2e/run.sh                              # the published zips, every release from minEsVersion
```

It needs Docker, jq and python3 (and gh without `--local`), takes a few minutes for Splunk to start, and writes `e2e/out/summary.md`.

A plugin zip installs only on the exact Elasticsearch version it was built for. Upgrading Elasticsearch means installing the matching zip (or rebuilding), and on Cloud, uploading it as a new extension.

### Releases

[`scripts/release.sh`](scripts/release.sh) publishes from your machine; there is no CI. It builds every Elasticsearch release from `minEsVersion` (in `plugin/gradle.properties`) onward that the `v<pluginVersion>` release has no zip for yet, tests them with `e2e/run.sh` when there is one, and uploads them. To ship a code change, bump `pluginVersion`, push, and run it: it creates the new release and builds it for every supported version.

## Interoperability and your data

This plugin exists so you can read **your own data** with another tool. Splunk buckets on your S3 storage hold events you ingested, and you own that content.

- The plugin contains no Splunk code, binaries or libraries, and doesn't need Splunk software to be installed or running.
- It only reads bucket files from storage you point it at, using credentials you supply. It never connects to a Splunk instance or service.
- Whether your agreement with Splunk affects how you use your bucket files is for you to check against your own terms.

The journal format has been publicly documented in open source since 2023. This plugin's decoder is derived from [fionera/splunker](https://github.com/fionera/splunker) (Go, Apache 2.0); see [NOTICE](NOTICE).

See also [ponquersohn/splunk_ddss_extractor](https://github.com/ponquersohn/splunk_ddss_extractor), an independent Python/Rust extractor also based on splunker.

## License

[Apache 2.0](LICENSE)

Splunk is a trademark or registered trademark of Splunk LLC (a Cisco company) in the United States and other countries. Elasticsearch, Elastic and ES|QL are trademarks of Elasticsearch B.V. This project is not affiliated with, endorsed by, or sponsored by Splunk, Cisco or Elastic.
