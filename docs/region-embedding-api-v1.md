# Region embedding API v1

This page is the normative contract for serving genomic region embeddings over HTTP.
Any server that implements it can give BEDbase the same BED file embeddings that
bbconf computes in-process with geniml's `Region2VecExModel`. bbconf is a client:
when the `embedding_server.region_url` config key is set, it uses
`bbconf.embedding_server.RegionEmbeddingServer` instead of loading the region model
(see [Client behavior](#client-behavior-bbconf-regionembeddingserver) for the part of
the API it uses). There is no shared library: each server and client keeps its own
models of these bodies, as with the Hugging Face TEI API. This page is the one
normative copy; other documentation should link here instead of copying it.

## General

- **One model per base URL** (like TEI). All paths are relative to `{base}`; for example `https://host/region/r2v-encode-hg38` or `http://localhost:8080`. A server that hosts several models gives each its own base URL.
- No version in the path. `GET {base}/info` reports `api_version: "1"`. Clients must refuse a server whose `api_version` major is not `1`.
- JSON in and out (UTF-8), except `POST {base}/embed_bed`, which takes a raw BED body.
- **Auth**: optional. If the server is configured with keys, every endpoint except `GET {base}/health` needs `Authorization: Bearer <key>`. Missing or wrong key returns 401 `Unauthorized`.
- Coordinates are BED style: 0-based, half-open `[start, end)`, integers.
- Embedding values are float32 numbers sent as JSON numbers. Clients cast to float32. Servers must not round to fewer digits than float32 shortest repr.

## `GET {base}/health`

- 200 `{"status": "ok"}` when the model is loaded and the server can embed.
- 503 with an error body (`error_type: "Unhealthy"`) while loading or after a fatal backend failure.
- Never needs auth.

## `GET {base}/info`

Response `InfoResponse`:

```json
{
  "api_version": "1",
  "model_id": "databio/r2v-encode-hg38",
  "model_sha": "a80ff79535f80af7460d4ba67b5728d329f9aca7",
  "model_type": "region2vec",
  "embedding_dim": 100,
  "universe": {
    "id": "sha256:fd661f0d0a31f6042fa655e6a76cf3b7c0c54f6b0c19667f9676e65f48c11bf3",
    "assembly": "hg38",
    "n_regions": 1063878
  },
  "pooling": ["mean", "none"],
  "max_client_batch_size": 50000,
  "max_upload_bytes": 104857600,
  "version": "0.1.0"
}
```

Field rules:

- `model_id`: the id a client compares against (bbconf compares it with its `path.region2vec` config value). For HF models, the repo id.
- `model_sha`: HF commit of the loaded snapshot, or `null` for a local model.
- `model_type`: `"region2vec"` for v1. It is a string, so other types can appear later.
- `universe.id`: `"sha256:"` + lowercase hex SHA-256 of the exact bytes of the universe file the tokenizer was built from (`universe.bed` from the HF repo). Two servers with the same universe report the same id.
- `universe.assembly`: genome assembly string, or `null` if unknown (HF r2v repos do not record it; the operator supplies it).
- `universe.n_regions`: number of non-empty lines in the universe file (not counting special tokens).
- `pooling`: the set-level pooling modes this server supports. v1 servers must support both `"mean"` and `"none"`.
- `max_client_batch_size`: max number of regions in one `POST /embed` request.
- `max_upload_bytes`: max body size for `POST /embed_bed`, counted on the bytes as sent (compressed if gzip).
- `version`: version of the server implementation. Informational only.

## `POST {base}/embed`

Request `EmbedRequest`:

```json
{"regions": [["chr1", 104896, 105048], ["chr2", 5000, 6000]], "pooling": "mean"}
```

- `regions`: list of exactly-3-element arrays `[chrom: str (non-empty), start: int >= 0, end: int >= start]`. Order matters; the server embeds in the order given. Extra BED columns are not allowed (the client strips them). Zero-width regions (`start == end`) are allowed; they tokenize to `<unk>`.
- `pooling`: `"mean"` (default) or `"none"`.

Response `EmbedResponse`:

```json
{"embeddings": [[0.0123, -0.4561, ...]], "n_regions": 2, "n_tokens": 3, "n_unmatched": 0}
```

Semantics (normative; this is what bedbase computes locally):

1. Each region is tokenized alone against the universe: its tokens are all universe regions that overlap it (gtars overlap rules). A region that overlaps nothing gets the single `<unk>` token.
2. Each region's vector = the model's within-region pooling (the model config's `pooling_method`; `"mean"` for r2v-encode-hg38) over its token embedding rows. An unmatched region's vector is the `<unk>` embedding row.
3. `pooling: "none"`: `embeddings` holds `n_regions` vectors, one per input region, in input order.
4. `pooling: "mean"`: `embeddings` holds exactly one vector, `numpy.mean(per_region_vectors_float32, axis=0)`, with unmatched regions **included**. No normalization.
5. `n_regions` = number of input regions. `n_tokens` = total universe tokens hit across all regions (`<unk>` not counted). `n_unmatched` = number of regions that hit no universe region.

**Parity.** For the same regions in the same order and the same model files, a server's vectors cast to float32 must equal geniml's `Region2VecExModel.encode(regions)` (for `"none"`) and `np.mean(Region2VecExModel.encode(regions), axis=0)` (for `"mean"`) within `atol=1e-6`.

Implementation note for bit-exact servers: torch's within-region sum depends on the padded batch shape, so per-region vectors can differ in the last float bit unless the server pads and embeds in batches of 64 consecutive regions, as `Region2VecExModel.encode` does by default. Thread count does not matter.

## `POST {base}/embed_bed`

For large region sets (bedhost accepts up to 5,000,000 regions; that is too big for JSON).

- Query parameter `pooling=mean|none` (default `mean`).
- Body: the raw BED file bytes. `Content-Type: text/plain` for plain BED, `application/gzip` for gzipped BED, or `application/octet-stream` (what bbconf sends). Servers detect gzip by the magic bytes `1f 8b`, whatever the content type.
- Parsing: the normative parser for v1 is `gtars.models.RegionSet` (the parser bedhost uses on uploads), using the first three columns. A server can write the body to a temp file and call `RegionSet(path)`.
- **Region order**: `RegionSet` sorts regions by (chrom as a string, start), keeping file order for ties. Regions are embedded in that order, and `"none"` vectors are returned in that order. This is the same region set and order bedbase embeds for a BED file, so the `"mean"` vector matches bedbase's `_embed_file` vector to within float32 rounding (differences below 1e-6 per value).
- Response: `EmbedResponse`, same semantics as `/embed`.
- Body bigger than `max_upload_bytes` returns 413. A file that will not parse returns 422. A file with zero regions (or an empty body) returns 400 `Empty`.

## Errors

Every non-2xx response from the API has body `ErrorResponse`:

```json
{"error": "human readable message", "error_type": "Validation"}
```

| Status | `error_type` | When |
|---|---|---|
| 400 | `Empty` | no regions (`regions: []`, or a BED with zero regions) |
| 401 | `Unauthorized` | missing or wrong bearer key |
| 413 | `Validation` | more than `max_client_batch_size` regions, or body bigger than `max_upload_bytes` |
| 422 | `Validation` | malformed body or region (wrong types, `end < start`, `start < 0`, empty chrom, unknown `pooling`, BED that will not parse) |
| 424 | `Backend` | the model failed while embedding |
| 429 | `Overloaded` | the server is at its concurrency limit; the client may retry (and may send `Retry-After`) |
| 503 | `Unhealthy` | the model is not loaded or the server is broken |

Clients map an unrecognized body (for example a proxy's 502 HTML page) to an error by status code.

## Client behavior (bbconf `RegionEmbeddingServer`)

bbconf embeds whole BED files and uses two endpoints only. It never calls `/embed`, `/health`, or `pooling=none`.

- **Startup:** `GET /info`. bbconf stops if `api_version` is not major `1`, if `model_type` is not `region2vec`, or if neither `model_id` nor `served_model_name` (an optional extra field) is the configured `path.region2vec`. It reads `embedding_dim` and stops if that differs from the vector size of the Qdrant file collection. Any other problem (the server can't be reached, answers 404, or rejects the key) logs a warning and bbconf starts anyway; region embedding fails until the server is fixed. A 401, 403 or 404 is remembered, so bbconf must be restarted after it is fixed. If the server could not be reached at startup, the version and model checks run on the first request that needs it; the vector size is not checked then.
- **Embedding:** one `POST /embed_bed?pooling=mean` per BED file, with the whole file as the body; bbconf never splits a file. A file on disk is sent as its own bytes (`application/octet-stream`, plain or gzipped). A gtars `RegionSet` (what BEDbase builds from an upload) is written as gzipped BED in its own order and sent. `RegionSet` sorts regions by (chrom, start) when it loads a file, so the server's parse keeps that order, and the `"mean"` vector matches bbconf's local `np.mean(Region2VecExModel.encode(region_set), axis=0)` to within float32 rounding (differences below 1e-6 per value). A body over `max_upload_bytes` fails with the server's 413.
- **Retries:** on 429 and 503, and on connection errors, inside a 60 second budget per file, waiting for the server's `Retry-After` when it sends one, else a short backoff. A `Retry-After` that does not fit in the budget (a daily quota, say) is not waited for. Other statuses are not retried, and a read timeout ends the request. A server that has not answered since startup first gets 5 seconds to answer `GET /info`; requests that arrive meanwhile wait for that check only within those 5 seconds.
- **Errors:** a 400, 413 or 422 becomes `bbconf.exceptions.EmbeddingInputError`, with the status and the body's `error` as its `reason`. BEDbase shows that reason to the user as is, so it must not name server paths or addresses; a body without an `error` gives a generic reason. Any other non-2xx response that is not retried, or is still an error after the retries (or an unreachable server), becomes `EmbeddingServerError`, naming the status and the body's `error`, for the log.

## Versioning

Additive changes (new optional response fields, new `model_type` values, new endpoints) are allowed within v1. Any change to the meaning of `"mean"`, to the meaning of an existing field, or to the status code for an error requires v2.

## curl examples

```bash
BASE=http://localhost:8080
KEY=secret   # only if the server needs a key

curl $BASE/health
curl -H "Authorization: Bearer $KEY" $BASE/info

curl -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"regions": [["chr1", 104896, 105048], ["chr2", 5000, 6000]], "pooling": "mean"}' \
  $BASE/embed

# a gzipped BED file, one vector per region
curl -H "Authorization: Bearer $KEY" -H "Content-Type: application/gzip" \
  --data-binary @peaks.bed.gz "$BASE/embed_bed?pooling=none"

# a plain BED file, one set vector
curl -H "Authorization: Bearer $KEY" -H "Content-Type: text/plain" \
  --data-binary @peaks.bed "$BASE/embed_bed?pooling=mean"
```

## JSON Schemas

The wire format of each body, as JSON Schema (from the Pydantic models, `Model.model_json_schema()`). A FastAPI server also serves its full OpenAPI document.

### `InfoResponse`

```json
{
  "$defs": {
    "UniverseInfo": {
      "properties": {
        "id": {
          "title": "Id",
          "type": "string"
        },
        "assembly": {
          "anyOf": [
            {
              "type": "string"
            },
            {
              "type": "null"
            }
          ],
          "title": "Assembly"
        },
        "n_regions": {
          "title": "N Regions",
          "type": "integer"
        }
      },
      "required": [
        "id",
        "assembly",
        "n_regions"
      ],
      "title": "UniverseInfo",
      "type": "object"
    }
  },
  "properties": {
    "api_version": {
      "title": "Api Version",
      "type": "string"
    },
    "model_id": {
      "title": "Model Id",
      "type": "string"
    },
    "model_sha": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "title": "Model Sha"
    },
    "model_type": {
      "title": "Model Type",
      "type": "string"
    },
    "embedding_dim": {
      "title": "Embedding Dim",
      "type": "integer"
    },
    "universe": {
      "$ref": "#/$defs/UniverseInfo"
    },
    "pooling": {
      "items": {
        "enum": [
          "mean",
          "none"
        ],
        "type": "string"
      },
      "title": "Pooling",
      "type": "array"
    },
    "max_client_batch_size": {
      "title": "Max Client Batch Size",
      "type": "integer"
    },
    "max_upload_bytes": {
      "title": "Max Upload Bytes",
      "type": "integer"
    },
    "version": {
      "title": "Version",
      "type": "string"
    }
  },
  "required": [
    "api_version",
    "model_id",
    "model_sha",
    "model_type",
    "embedding_dim",
    "universe",
    "pooling",
    "max_client_batch_size",
    "max_upload_bytes",
    "version"
  ],
  "title": "InfoResponse",
  "type": "object"
}
```

### `HealthResponse`

```json
{
  "properties": {
    "status": {
      "const": "ok",
      "title": "Status",
      "type": "string"
    }
  },
  "required": [
    "status"
  ],
  "title": "HealthResponse",
  "type": "object"
}
```

### `EmbedRequest`

```json
{
  "additionalProperties": false,
  "properties": {
    "regions": {
      "items": {
        "maxItems": 3,
        "minItems": 3,
        "prefixItems": [
          {
            "minLength": 1,
            "type": "string"
          },
          {
            "minimum": 0,
            "type": "integer"
          },
          {
            "minimum": 0,
            "type": "integer"
          }
        ],
        "type": "array"
      },
      "title": "Regions",
      "type": "array"
    },
    "pooling": {
      "default": "mean",
      "enum": [
        "mean",
        "none"
      ],
      "title": "Pooling",
      "type": "string"
    }
  },
  "required": [
    "regions"
  ],
  "title": "EmbedRequest",
  "type": "object"
}
```

### `EmbedResponse`

```json
{
  "properties": {
    "embeddings": {
      "items": {
        "items": {
          "type": "number"
        },
        "type": "array"
      },
      "title": "Embeddings",
      "type": "array"
    },
    "n_regions": {
      "title": "N Regions",
      "type": "integer"
    },
    "n_tokens": {
      "title": "N Tokens",
      "type": "integer"
    },
    "n_unmatched": {
      "title": "N Unmatched",
      "type": "integer"
    }
  },
  "required": [
    "embeddings",
    "n_regions",
    "n_tokens",
    "n_unmatched"
  ],
  "title": "EmbedResponse",
  "type": "object"
}
```

### `ErrorResponse`

```json
{
  "properties": {
    "error": {
      "title": "Error",
      "type": "string"
    },
    "error_type": {
      "enum": [
        "Validation",
        "Empty",
        "Unauthorized",
        "Overloaded",
        "Unhealthy",
        "Backend"
      ],
      "title": "Error Type",
      "type": "string"
    }
  },
  "required": [
    "error",
    "error_type"
  ],
  "title": "ErrorResponse",
  "type": "object"
}
```
