# elastic-esql-datasource-splunk

An **ES|QL Data Federation** connector for Elasticsearch that queries **Splunk buckets where they already are**: SmartStore remote volumes and frozen archives on Amazon S3, S3-compatible storage, or a shared filesystem such as NFS. There's no thawing, no re-indexing, and Splunk doesn't need to be running.

```esql
FROM splunk_archive
| WHERE splunk.sourcetype == "cisco:asa"
| STATS events = COUNT(*) BY host.name
```

The plugin reads each bucket's `rawdata/journal` (gzip, zstd or lz4) and decodes it on the fly into ES|QL columns. Those include `@timestamp`, `message` (`_raw`), `host.name`, `splunk.index`/`host`/`source`/`sourcetype`, and every Splunk indexed field as `splunk.fields.*`.

> **Status: experimental.** ES|QL Data Federation is itself experimental in Elasticsearch 9.5, and this plugin builds on its internal SPI. Each plugin zip works with exactly one Elasticsearch version. This is a community project, not an official Elastic product.

> **Elasticsearch 9.5.4 and 9.5.5 only, for now.** From 9.5.6 Elasticsearch refuses connector plugins like this one
> for `FROM <dataset>` queries ([elastic/elasticsearch#162545](https://github.com/elastic/elasticsearch/pull/162545)):
> they install, but every query fails with `cannot be read through non-file source type`. The 9.5.6+ zips have been
> withdrawn from the releases. Support for newer versions needs a redesign, which is in progress.

## Requirements

- **Elasticsearch 9.5.4 or 9.5.5**, self-managed, Docker or Elastic Cloud Hosted. Serverless doesn't support plugins. For a version without a release zip, [build from source](#build-from-source).
- A license that includes ES|QL Data Federation (Enterprise, or a trial).
- Read access to the Splunk buckets from every Elasticsearch node, either:
  - in an S3 bucket (AWS or S3-compatible), or
  - on a filesystem mounted on every node under `path.repo`, such as an NFS share. This option is for self-managed and Docker only; see [Buckets on a shared filesystem](#buckets-on-a-shared-filesystem-nfs).

## Install

Download the plugin from [Releases](../../releases/latest). Each release has one zip per Elasticsearch version, such as `esql-datasource-splunk-0.2.6-es9.5.4.zip`; pick the one that matches your version exactly. Zips for new Elasticsearch releases up to `maxEsVersion` are added by `scripts/release.sh`.

### Self-managed

On **every** node:

```bash
bin/elasticsearch-plugin install file:///path/to/esql-datasource-splunk-0.2.6-es9.5.4.zip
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

Then add one or more **datasets**, each pointing at a bucket tree:

```
# SmartStore remote volume: the whole volume, or one index (…/volume/firewall)
PUT /_query/dataset/splunk_smartstore
{ "data_source": "splunk",
  "resource": "splunks3://my-smartstore-bucket/volume",
  "settings": { "access_key": "…", "secret_key": "…" } }

# Frozen archive on S3
PUT /_query/dataset/splunk_frozen
{ "data_source": "splunk",
  "resource": "splunks3://my-archive-bucket/frozen",
  "settings": { "access_key": "…", "secret_key": "…" } }

# Frozen archive on a shared filesystem (NFS), self-managed or Docker only
PUT /_query/dataset/splunk_frozen_nfs
{ "data_source": "splunk",
  "resource": "splunkfs:///mnt/splunk-frozen" }
```

Now query them:

```
POST /_query?format=txt
{ "query": "FROM splunk_smartstore | STATS events = COUNT(*) BY splunk.index, splunk.sourcetype" }
```

Or open **Discover** in ES|QL mode and run `FROM splunk_smartstore | LIMIT 100`.

**Credentials:** put S3 credentials on the **dataset**, not the data source, because on 9.5.4 connectors receive data-source secrets still encrypted. Use a read-only IAM user scoped to the bucket: `GET /_query/dataset/<name>` shows the keys to anyone allowed to call it.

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
- `No Splunk buckets (rawdata/journal*) found at [splunkfs:///…]`: the directory is readable but no bucket under it has a journal.

The S3 settings (`region`, `endpoint`, `access_key` and so on) don't apply to `splunkfs://`; every other setting does.

**Adding datasets in Kibana's UI:** you can add datasets there once the data source exists. Set **format** to **auto** or leave it empty. An explicit file format such as `parquet` or `csv` can route the dataset to Elasticsearch's built-in file reader instead.

## Settings

Each setting can go on the data source or on the dataset. A dataset setting wins.

| setting | meaning |
|---|---|
| `region` | S3 region. Default `us-east-1`. |
| `endpoint` | S3-compatible endpoint (MinIO, SeaweedFS…). Default: AWS. |
| `path_style` | Path-style S3 URLs. Default `true` when `endpoint` is set. |
| `access_key`, `secret_key`, `session_token` | Static S3 credentials. Omit them for a public bucket. |
| `earliest`, `latest` | Epoch seconds or ISO-8601. Buckets outside the range are skipped. |
| `index` | Report this index name for every bucket. |
| `index_pattern` | Regex over the bucket's path; group 1 is the index name. Use it for frozen archives in custom directory trees. |
| `fields` | `auto` (default) discovers indexed fields by sampling buckets. You can also give `none`, a list such as `user,src_ip`, or `auto,extra_field`. |
| `timestamp_field` | What fills `@timestamp`. Default `splunk.time` (Splunk's `_time`). Also accepts `splunk.index_time`, or an indexed field holding ISO-8601 or epoch values. |
| `connect_timeout_ms`, `request_timeout_ms` | S3 timeouts. Defaults 5000 and 300000. |

### Where the buckets can live

Discovery walks everything under the dataset's S3 prefix or `splunkfs` directory. Any directory that contains `rawdata/journal*`, SmartStore journal slices, or a loose `journal.gz`/`.zst`/`.lz4` counts as a bucket.

- **SmartStore:** the index name comes from the directory before `db/`. Duplicate uploads are resolved with `receipt.json`.
- **Frozen buckets:** buckets named `db_<newest>_<oldest>_<id>` also give each bucket's time range, so `earliest`/`latest` can skip whole buckets.
- **Replicated copies:** `rb_` copies of a `db_` bucket are read once.

Example of `index_pattern` for an archive laid out as `<year>/<month>/<index>/<bucket>/`:

```
"settings": { "index_pattern": "^[^/]+/[^/]+/([^/]+)/" }
```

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
- Frozen buckets that a custom coldToFrozenScript packed into .tar, .tar.gz or .zip files are skipped. Splunk's default frozen format (a plain bucket directory) and its compressed journals (gzip, zstd, lz4) are fully supported.

## Build from source

You only need Docker. The script pulls the matching Elasticsearch image to compile against, and builds in a JDK 21 Gradle container:

```bash
./build-plugin.sh                       # Elasticsearch 9.5.4 → dist/
ES_VERSION=9.5.5 ./build-plugin.sh      # another version
```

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
