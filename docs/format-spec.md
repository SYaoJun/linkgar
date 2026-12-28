# linkgar Format Specification (v0.1)

linkgar is a **link-centric (edge-primary)** graph data format for autonomous-driving lightweight HD maps.
It builds on top of the file layout and metadata of [GraphAr](https://github.com/apache/incubator-graphar) v1
with a backward-compatible `x_linkgar` extension block, used for:

1. **Storing road-feature properties directly on edges**: in an HD map, most attributes — `action`,
   foreground/background lanes (`fg_lane_ids` / `bg_lane_ids`), link geometry, etc. — are naturally
   bound to the link. Storing them on edges avoids the extra memory and random access caused by
   "vertex-side relation index + side-table joins".
2. **Physical separation of property groups**: properties with different access patterns/lifetimes are
   written into different chunk files; reads touch only the property-group files containing the
   requested columns.
3. **Explicit stable edge primary key (`edge_id` / `link_id`)**: one of three index modes maps
   `edge_id` to a CSR row in O(1) or O(log E), enabling single-edge `ReadLink(link_id)` queries.
4. **Parquet persistence + Arrow IPC mirror dual-write**: Parquet is the canonical store, and
   Arrow IPC (64-byte aligned) is an optional mmap zero-copy read mirror.

> Unrecognized `x_linkgar` fields are ignored by standard GraphAr readers (top-level extension keys
> in YAML); physical files and column naming follow GraphAr v1 conventions.

---

## 1. Directory Layout

Given `prefix: ./` in `graph.yml`, all relative paths are located under the dataset root
(hereinafter *data root*). A typical layout (using `lane` vertices and `lane_link_lane` edges as examples):

```
hdmap.graph.yml                          # graph-level metadata
lane.vertex.yml                          # vertex metadata (GraphAr convention <type>.vertex.yml)
lane_lane_link_lane_lane.edge.yml        # edge metadata (<src>_<edge>_<dst>.edge.yml)

vertex/lane/
  vertex_count                           # 8-byte raw int64 (little-endian)
  identity/chunk0                        # vertex property-group chunk (Parquet, extensionless)
  identity/chunk1
  geometry/chunk0
  geometry/chunk1

edge/lane_link_lane/
  ordered_by_source/
    vertex_count                         # 8-byte raw int64: number of source vertices
    edge_count0                          # 8-byte raw int64: edge count of source vertex chunk 0
    edge_count1
    offset/chunk0                        # _graphArOffset (int64, local_vertices + 1)
    offset/chunk1
    adj_list/part0/chunk0                # _graphArSrcIndex + _graphArDstIndex
    adj_list/part0/chunk1
    adj_list/part1/chunk0
    identity/part0/chunk0                # edge property-group chunk (property columns only, row-aligned with adj_list)
    lane_context/part0/chunk0
    geometry/part0/chunk0
  index/
    lane_link_lane_index.arrow           # edge_id -> CSR ordinal sidecar (dense / sorted)

arrow/                                   # Arrow IPC mmap mirror (x_linkgar.arrow_cache_root)
  vertex/lane/identity/chunk0.arrow
  edge/lane_link_lane/ordered_by_source/adj_list/part0/chunk0.arrow
  edge/lane_link_lane/ordered_by_source/identity/part0/chunk0.arrow
  ...
```

Naming rules (identical to Apache GraphAr v1):

| Object | Path (relative to data root) | Columns |
| --- | --- | --- |
| Vertex property-group chunk | `{vertex.prefix}{pg.prefix}chunk{n}` | `_graphArVertexIndex` (int64) + property columns |
| Vertex count | `{vertex.prefix}vertex_count` | raw int64 (8-byte little-endian binary) |
| Adjacency list chunk | `{edge.prefix}{adj.prefix}adj_list/part{vc}/chunk{ec}` | `_graphArSrcIndex`, `_graphArDstIndex` (int64) |
| Offset table | `{edge.prefix}{adj.prefix}offset/chunk{vc}` | `_graphArOffset` (int64), length `local_vertices + 1` |
| Edge property-group chunk | `{edge.prefix}{adj.prefix}{pg.prefix}part{vc}/chunk{ec}` | property columns only (row-aligned one-to-one with adjacency chunk) |
| Directed edge count | `{edge.prefix}{adj.prefix}edge_count{vc}` | raw int64 (8-byte little-endian binary) |
| Edge source-vertex count | `{edge.prefix}{adj.prefix}vertex_count` | raw int64 (8-byte little-endian binary) |
| Edge primary-key index | `{edge.prefix}index/{edge_type}_index.arrow` | see Section 4 |

- `{edge.prefix}{adj.prefix}` defaults to `{edge.prefix}ordered_by_source/` (when `adj_lists[].prefix` is empty).
- `vc` is the source vertex chunk index; `ec` is the edge chunk index within that vertex chunk.
- Files are extensionless (GraphAr convention); `file_type` is declared as `parquet` in metadata.

---

## 2. Metadata

### 2.1 `<name>.graph.yml`

Standard GraphAr fields + `x_linkgar`:

```yaml
name: hdmap_demo
prefix: ./
vertices:
  - lane.vertex.yml
edges:
  - lane_lane_link_lane_lane.edge.yml
version: gar/v1
x_linkgar:
  version: linkgar/v1
  arrow_cache_root: arrow/     # Arrow IPC mirror root (relative to data root); empty/missing means no mirror
```

On load, file names listed in the `vertices` / `edges` lists are honored; `edges` may be omitted
(an empty graph is not allowed).

### 2.2 `<type>.vertex.yml`

```yaml
type: lane
chunk_size: 4096
prefix: vertex/lane/property_groups:
  - prefix: identity/
    file_type: parquet
    properties:
      - name: lane_id
        data_type: int64
        is_primary: false
        is_nullable: true
  - prefix: geometry/
    file_type: parquet
    properties:
      - name: points_xy
        data_type: list<float>
        is_primary: false
        is_nullable: true
      - name: length
        data_type: double
        is_primary: false
        is_nullable: true
version: gar/v1
```

- The internal vertex id is its write row index `0..N-1` (continuous across chunks); the
  `_graphArVertexIndex` column stores this global id explicitly.
- `chunk_size` is the maximum number of rows per vertex chunk; chunk `c` has
  `min(chunk_size, N - c * chunk_size)` rows.

### 2.3 `<src>_<edge>_<dst>.edge.yml`

```yaml
src_type: lane
edge_type: lane_link_lane
dst_type: lane
chunk_size: 16384            # max number of edges per edge chunk
src_chunk_size: 4096         # number of vertices per source vertex chunk
dst_chunk_size: 4096
directed: true
prefix: edge/lane_link_lane/
adj_lists:
  - ordered: true
    aligned_by: src
    file_type: parquet
property_groups:
  - prefix: identity/
    file_type: parquet
    properties:
      - name: link_id
        data_type: int64
        is_primary: false
        is_nullable: true
      - name: action
        data_type: int32
        is_primary: false
        is_nullable: true
      - name: action_label
        data_type: string
        is_primary: false
        is_nullable: true
  - prefix: lane_context/
    file_type: parquet
    properties:
      - name: fg_lane_ids
        data_type: list<int64>
        is_primary: false
        is_nullable: true
      - name: bg_lane_ids
        data_type: list<int64>
        is_primary: false
        is_nullable: true
      - name: is_virtual
        data_type: bool
        is_primary: false
        is_nullable: true
  - prefix: geometry/
    file_type: parquet
    properties:
      - name: points_xy
        data_type: list<float>
        is_primary: false
        is_nullable: true
      - name: length
        data_type: double
        is_primary: false
        is_nullable: true
version: gar/v1
x_linkgar:
  version: linkgar/v1
  edge_primary: true
  primary_key: link_id
  index:
    mode: dense                # identity | dense | sorted
    base_id: 100000            # written only for identity / dense
    count: 80000
    file_type: arrow
    path: edge/lane_link_lane/index/lane_link_lane_index.arrow   # written only for dense / sorted
```

`x_linkgar` extension fields:

| Field | Meaning |
| --- | --- |
| `version` | `linkgar/v1` |
| `edge_primary` | `true` means this edge type has an explicit primary key and supports random access by `edge_id` |
| `primary_key` | primary-key property name (must be declared in `property_groups` and typed `int64`) |
| `index.mode` | `identity` / `dense` / `sorted`, auto-selected at write time |
| `index.base_id` | minimum `edge_id` under `identity`/`dense` |
| `index.count` | total number of edges |
| `index.file_type` | always `arrow` (the sidecar is always an Arrow IPC file) |
| `index.path` | sidecar file path (relative to data root); no file / empty in `identity` mode |

> The writer allows `index.mode` to be empty at `GraphWriter::Create` time (index not yet built);
> `WriteEdgeType` builds it and back-fills metadata. After `Close()`, metadata on disk always
> contains a complete `index`.

---

## 3. Physical File Details

### 3.1 Vertex Chunks

Each vertex property group is an independent file:

- `_graphArVertexIndex`: `int64`, the global vertex id of each row in this chunk.
- Remaining columns are the properties declared for this property group, in metadata order.
- Contains only columns of this property group, not columns of other groups.

### 3.2 Edge Chunks and CSR Layout

The writer accepts a logical edge table (columns: `src`, `dst`, and all declared properties),
then performs a **stable sort by `src`**:

1. The relative order of edges with the same `src` is preserved as input row order (stable sort).
2. The sorted global position is the **CSR ordinal** (`0..E-1`), numbered contiguously by increasing `vc`.
3. Source vertex chunk `vc` covers source vertices
   `[vc * src_chunk_size, min(V, (vc+1) * src_chunk_size))`; its edge count is written to
   `edge_count{vc}` (raw int64), with `local_vertices` being the number of source vertices in this chunk.
4. `_graphArOffset` inside `offset/chunk{vc}` is a prefix-sum array of length `local_vertices + 1`:
   `_graphArOffset[i]` is the start position of vertex `vc * src_chunk_size + i` in this vertex
   chunk's edge sequence; the trailing element equals `edge_count{vc}`.
5. This vertex chunk's edge sequence is split by `chunk_size` into
   `ec = 0..ceil(edge_count{vc} / chunk_size) - 1`:
   - `adj_list/part{vc}/chunk{ec}`: `_graphArSrcIndex`, `_graphArDstIndex`, two int64 columns.
   - Each property group `pg` writes `{pg.prefix}part{vc}/chunk{ec}`: property columns of that
     group only, with the same row count/order as the adjacency chunk, so they can be read and
     concatenated by row index directly.

### 3.3 Canonical Parquet Files

Parquet files written by the writer use: configurable compression (default `lz4`,
options `zstd`/`snappy`/`none`), dictionary encoding enabled, statistics enabled, `ARROW:schema`
metadata written, and a single row group per chunk file. Canonical files are a complete,
self-contained read path; they can be read without depending on the Arrow mirror.

### 3.4 Arrow IPC Mirror (Optional Acceleration Layer)

When `options.write_arrow_cache = true` (default) and `x_linkgar.arrow_cache_root` is non-empty
(default `arrow/`), each canonical chunk file is mirrored under the data root as:

```
{arrow_cache_root}{canonical_rel_path}.arrow
```

- Content: a single-RecordBatch Arrow IPC file with the same schema as the corresponding Parquet file.
- Written with `IpcWriteOptions::alignment = 64`, so buffers are naturally aligned and suitable
  for mmap zero-copy.
- The reader prefers `MemoryMappedFile` + `RecordBatchFileReader`; slicing columns/rows copies no
  data, and Arrow memory-pool usage is approximately 0. If a chunk's mirror is missing, the reader
  falls back to Parquet per file.
- The reader can configure a capacity-limited LRU cache (`OpenOptions::arrow_table_cache_size`,
  default 64) to reuse already-mmap'd chunk tables, avoiding repeated mmap and footer parsing;
  0 disables the cache.
- With `write_arrow_cache = false`, no `arrow/` directory or mirror is produced; the edge index
  sidecar is unaffected.

---

## 4. edge_id Primary-Key Index

### 4.1 CSR Ordinal and Chunk Location

`LocateByEdgeId(edge_type, edge_id)` returns:

```
LinkLocation { vertex_chunk, edge_chunk, row_in_chunk, csr_ordinal }
```

Mapping formulas:

```
vchunk_prefix[0] = 0
vchunk_prefix[i+1] = vchunk_prefix[i] + edge_count{i}
vc   = upper_bound(vchunk_prefix, ordinal) - 1
local = ordinal - vchunk_prefix[vc]
ec    = local / chunk_size
row   = local % chunk_size
```

`vchunk_prefix` is built from the raw int64 `edge_count{vc}` files and cached on the reader the
first time the index is needed; `vchunk_prefix.back()` must equal `index.count`, otherwise it is
treated as a metadata inconsistency error.

### 4.2 Three Index Modes

Auto-selected during `WriteEdgeType` based on the primary-key distribution:

| Mode | Condition | Extra storage | Query complexity | Sidecar content |
| --- | --- | --- | --- | --- |
| `identity` | `max_id - min_id == E - 1` and the CSR ordinal of each `edge_id = base_id + i` is exactly `i` | 0 bytes | O(1) | no file |
| `dense` | `max_id - min_id == E - 1` but identity condition not met | 4 bytes/edge | O(1) | single column `row: int32`, length E; `row[id - base_id] = ordinal` |
| `sorted` | primary keys not contiguous | 16 bytes/edge | O(log E) | `id: int64` ascending + `ordinal: int64` |

Edge-case behavior:

- Writing fails when primary keys are null, duplicated, or edge count exceeds `2^31 - 1` (`INT32_MAX`).
- E == 0: recorded directly as `identity`, `base_id = 0`, `count = 0`, no sidecar.
- On read, `identity`/`dense` check `base_id <= id < base_id + count`; `sorted` uses binary search.
  A miss returns `KeyError` ("not found").
- `dense` / `sorted` sidecars are always Arrow IPC files (unaffected by `write_arrow_cache` and
  not counted among Parquet files), at path `{edge.prefix}index/{edge_type}_index.arrow`,
  relative to the data root.

---

## 5. Data Types

| Metadata `data_type` | Arrow type |
| --- | --- |
| `bool` | boolean |
| `int32` | int32 |
| `int64` | int64 |
| `float` | float32 |
| `double` | float64 |
| `string` | utf8 (`large_utf8` is also normalized to `string` on read) |
| `date` | date32 |
| `timestamp` | timestamp[ms] |
| `list<T>` | list<T>, where `T` may be bool/int32/int64/float/double/string (nested list/date/timestamp unsupported) |

Reserved names and constraints:

- Edge property names must not use `src` or `dst` (reserved endpoint columns of the logical edge table).
- Physical columns `_graphArVertexIndex`, `_graphArSrcIndex`, `_graphArDstIndex`, `_graphArOffset`
  are internal reserved columns.
- Within one vertex/edge type, property names are unique across property groups; property-group
  `prefix` is unique.
- Vertices and edges each must have at least one property group; edges must declare at least one
  `ordered_by_source` adjacency list.

---

## 6. Write and Read Semantics

### 6.1 Writer (`GraphWriter`)

- `GraphWriter::Create(dataset_dir, GraphInfo, WriteOptions)`: validates metadata, creates
  directories, fills in default `x_linkgar` values (`version=linkgar/v1`, `arrow_cache_root=arrow/`),
  and validates compression parameters. No metadata file is written at this point.
- `WriteVertexType(vertex_type, table)`: logical vertex table columns = all declared vertex
  properties (any column order); validates that columns are complete, no extra columns, and types
  match declarations; writes each property-group chunk, `vertex_count`, and mirror by chunk.
- `WriteEdgeType(edge_type, table[, src_vertex_count])`:
  - Input columns = `src` (int64), `dst` (int64) + all declared edge properties; validates
    columns/types/endpoint ranges (endpoints must be non-negative; if the source/destination vertex
    type has already been written, an upper-bound check is also performed).
  - After stable sorting, writes CSR files; if `x_linkgar.edge_primary = true` and
    `options.build_edge_index = true` (default), builds and writes the index sidecar and back-fills
    `index` in metadata.
  - When called standalone without `src_vertex_count`, the source vertex type must have been written
    previously.
- `Close()`: validates final metadata and writes `*.graph.yml`, vertex/edge YAML, and index info.
  Metadata is only persisted at `Close()`, so half-written datasets are not mistaken for valid
  datasets. Writing again after close is an error.
- `WriteOptions`:
  - `write_arrow_cache` (default true): whether to write Arrow IPC mirrors.
  - `build_edge_index` (default true): whether to build an index for `edge_primary` edge types.
  - `parquet_compression` (default `"lz4"`): `lz4` / `zstd` / `snappy` / `none`.

### 6.2 Reader (`GraphReader`)

- `GraphReader::Open(dir_or_graph_yml, OpenOptions)`: accepts a dataset directory (containing a
  single `*.graph.yml`) or a `.graph.yml` path; loads and validates all metadata.
- `OpenOptions`:
  - `prefer_arrow_cache` (default true): prefer reading Arrow IPC mirrors, falling back to
    Parquet when missing; set false to force the canonical Parquet path.
  - `arrow_table_cache_size` (default 64): number of entries in the mmap'd chunk-table LRU cache;
    0 disables it.
- Counts: `VertexCount`, `EdgeCountsPerVertexChunk`, `TotalEdges`.
- Raw chunk reads:
  - `ReadVertexPropertyGroup(vertex, group, chunk[, columns])`
  - `ReadAdjListChunk(edge, vc, ec[, columns])`
  - `ReadEdgePropertyGroup(edge, group, vc, ec[, columns])`
  - `ReadOffsets(edge, vc)`
  - empty `columns` means all columns; projection by in-file column name is supported.
- `LocateByEdgeId(edge, edge_id)`: returns `LinkLocation` per the mapping in Section 4.
- `ReadLink(edge, edge_id, groups, columns, include_endpoints)`:
  - Empty `groups` means all property groups; when non-empty, only listed groups are allowed
    (unknown groups are an error).
  - Empty `columns` means all properties of the selected groups; when non-empty, each column must
    exist within the selected groups.
  - **Only opens and reads the property-group chunk files containing the selected columns**
    (the core benefit of namespace/group separation).
  - When `include_endpoints = true`, the result's first two columns are `src`, `dst`, followed by
    selected columns in metadata property-group order and in-group property order; `false` means
    property columns only.
  - A single-edge query touches only the adjacency chunk needed for location, the relevant
    property-group chunks (plus the first-time index load).
- `GetOutEdges(edge, src_vertex, groups, columns, include_endpoints)`:
  - Reads `_graphArOffset` of the vertex chunk containing that vertex and slices `[begin, end)`;
  - When spanning multiple edge chunks, reads chunk-by-chunk and horizontally concatenates the
    selected columns, vertically concatenating into a single table;
  - With no outgoing edges, returns a table with 0 rows but a complete schema (columns include
    `src`,`dst` when endpoints are requested).
- Error handling: unknown vertex/edge types, unknown property groups/columns, out-of-range
  parameters, and missing edge primary keys all return a non-OK `arrow::Status` (unknown-key
  class uses `KeyError`; format/parameter class uses `Invalid`).

---

## 7. v0.1 Support Scope and Limitations

- Only `ordered_by_source` adjacency lists are supported (`adj_lists` must contain
  `ordered=true, aligned_by=src`); `ordered_by_destination` etc. are not yet supported.
- Only property groups and adjacency lists with `file_type: parquet` are supported (Arrow IPC is
  an auto-generated mirror, not an independent `file_type`).
- Edge primary keys support a single `int64` property only; per edge type the edge-count cap is
  `2^31 - 1`.
- `GraphReader` is not thread-safe (a single instance must not be called concurrently across
  threads); different threads may use their own instances — underlying files are read-only and mmap
  mirrors are shareable.
- Updates/appends are not supported; a dataset is written in one complete pass. Chunked writes
  (streaming build by vertex/edge chunk) are left for future extension.

## 8. Possible Future Extensions

- `ordered_by_destination` / bidirectional adjacency lists and `aligned_by: dst`.
- Streaming chunked vertex/edge writes and incremental index building.
- Vertex primary-key index (`vertex_primary`, analogous to `edge_primary`).
- Compressed mirrors (Arrow IPC compression) and per-property-group mirror generation toggles.
- Mirror strategies for other GraphAr file_types such as Zarr/ORC.
