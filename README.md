# linkgar — Edge-Centric Storage Graph Format for Autonomous-Driving HD Maps (C++)

`linkgar` is a C++ storage format and library, a GraphAr v1-compatible superset, for storing
autonomous-driving map (lightweight HD Map / HD Map) data.
It stores features that are naturally bound to road links in HD maps (e.g. `action`,
foreground/background lanes `fg_lane_ids`/`bg_lane_ids`, link geometry, etc.)
**directly as edge properties**, indexed via an explicit `edge_id` primary key plus
property-group-physically-separated Parquet chunks and Arrow IPC mmap mirrors, optimizing
both memory footprint and random-access speed.

- Format specification: [docs/format-spec.md](docs/format-spec.md)
- Namespace: `linkgar`; C++20; depends on Apache Arrow / Parquet / ArrowCompute (verified on Arrow 25.0.0)

## Core Features

1. **Edge-Centric Storage (GraphAr-Compatible Superset)**
   - Reuses `.graph.yml` / `.vertex.yml` / `.edge.yml`, GraphAr paths, and internal column conventions
     (`_graphArVertexIndex`, `_graphArSrcIndex`, `_graphArDstIndex`, `_graphArOffset`,
     extensionless chunk files, 8-byte raw int64 count files).
   - Adds an `x_linkgar` extension block that standard GraphAr readers can ignore.
2. **Property-Group Separation and Column Pruning**
   - Edge property groups such as `identity` / `lane_context` / `geometry` are persisted as separate chunk files.
   - `ReadLink` / `GetOutEdges` touch only the relevant files for the requested property groups and columns.
3. **edge_id Primary-Key Index (Three Adaptive Modes)**
   - `identity`: zero extra storage when `edge_id` matches CSR order, O(1).
   - `dense`: 4-byte/edge int32 lookup table when primary keys are contiguous but out of order, O(1).
   - `sorted`: `(id, ordinal)` int64 pairs when primary keys are sparse, O(log E).
   - Automatically decided at write time; metadata records `mode/base_id/count/path`.
4. **Parquet Persistence + Arrow IPC Mirror Dual-Write**
   - Parquet (LZ4 compression by default, dictionary encoding, statistics) is the canonical store and fallback path.
   - Each chunk additionally writes a 64-byte-aligned Arrow IPC file (mirrored path under `arrow/` with `.arrow` extension);
     the reader `MemoryMappedFile` zero-copy slices it, with an LRU chunk table cache (default 64 entries, can be disabled).
5. **No External YAML Dependency**: built-in lightweight YAML parser/serializer.

## Build

Requirements: CMake ≥ 3.20, C++20 compiler, Apache Arrow/Parquet/ArrowCompute (with CMake packages).
On macOS, install via Homebrew: `brew install apache-arrow`.

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH=/opt/homebrew
cmake --build build -j
```

## Run Tests and Demo

```bash
# Tests (6 case groups: YAML/metadata round-trip, full read/write pipeline,
# three index modes, error & recovery, options & empty edges)
./build/test_linkgar build/test_data

# Demo: synthesize an HD map of 40,000 lane vertices / 80,000 link edges
# and benchmark random-access performance
./build/hdmap_demo build/demo_data
```

Reference demo output on this machine (Apple Silicon, Release):

```
vertex [lane]: 40000 vertices, 10 chunks, parquet 20 files / 2.04 MB, arrow 20 files / 4.14 MB
edge [lane_link_lane]: 80000 edges, 10 edge chunks, parquet 50 files / 5.64 MB,
                       arrow 51 files / 13.71 MB, index_mode=dense
vertex write time: ~46 ms, edge+index write time: ~134 ms

LocateByEdgeId: 200000 lookups avg ~79 ns/lookup (dense)

Random point query ReadLink(identity group, columns=action/action_label):
  Arrow IPC mmap (5000 iters): avg 3.3 us, p50 3.0 us, p99 5.9 us
  Parquet decode   ( 100 iters): avg 472 us, p50 452 us, p99 687 us

Per-read memory footprint (Arrow memory pool, one link's identity projection):
  Arrow IPC mmap: 0.0 KB   (zero-copy slice)
  Parquet decode: 218.1 KB (must decode the entire chunk)

CSR adjacency traversal GetOutEdges (1000 source lanes, 2000 edges):
  avg 5.2 us, p50 4.5 us, p99 40.5 us
```

## Quick Start

### Define Metadata

```cpp
#include "linkgar/writer.h"
#include "linkgar/reader.h"
#include "linkgar/arrow_util.h"

using namespace linkgar;

Property Prop(std::string name, std::string type) {
  Property p; p.name = std::move(name); p.data_type = std::move(type); return p;
}
PropertyGroup Group(std::string prefix, std::vector<Property> props) {
  PropertyGroup g; g.prefix = std::move(prefix); g.file_type = "parquet";
  g.properties = std::move(props); return g;
}

GraphInfo info;
info.name = "hdmap";
info.prefix = "./";
info.x_linkgar.version = "linkgar/v1";
info.x_linkgar.arrow_cache_root = "arrow/";

VertexInfo lane;
lane.type = "lane";
lane.chunk_size = 4096;
lane.prefix = "vertex/lane/";
lane.property_groups.push_back(
    Group("identity/", {Prop("lane_id", "int64"), Prop("speed_limit", "float")}));
info.vertices.push_back(lane);

EdgeInfo link;
link.src_type = "lane";
link.edge_type = "lane_link_lane";
link.dst_type = "lane";
link.chunk_size = 16384;
link.src_chunk_size = 4096;
link.dst_chunk_size = 4096;
link.prefix = "edge/lane_link_lane/";
link.adj_lists.push_back(AdjacentList{/*ordered=*/true, /*aligned_by=*/"src",
                                      /*file_type=*/"parquet", /*prefix=*/""});
link.property_groups.push_back(Group(
    "identity/", {Prop("link_id", "int64"), Prop("action", "int32"),
                  Prop("action_label", "string")}));
link.property_groups.push_back(Group(
    "lane_context/", {Prop("fg_lane_ids", "list<int64>"),
                      Prop("bg_lane_ids", "list<int64>"), Prop("is_virtual", "bool")}));
link.x_linkgar.version = "linkgar/v1";
link.x_linkgar.edge_primary = true;
link.x_linkgar.primary_key = "link_id";
info.edges.push_back(link);
```

### Writing

```cpp
auto writer = GraphWriter::Create("data/hdmap", info).ValueOrDie();

// Vertex table: columns = declared vertex properties (any order);
// the row index is the internal vertex id.
auto lane_table = MakeTable(
    {"lane_id", "speed_limit"},
    {Int64ArrayFromVector({1000, 1001, 1002}), FloatArrayFromVector({60.f, 60.f, 40.f})});
auto vstats = writer->WriteVertexType("lane", lane_table).ValueOrDie();

// Edge table: columns = src, dst + all declared edge properties;
// row order is arbitrary (stably sorted by src at write time).
auto link_table = MakeTable(
    {"src", "dst", "link_id", "action", "action_label", "fg_lane_ids", "bg_lane_ids",
     "is_virtual"},
    {Int64ArrayFromVector({2, 0, 1}),
     Int64ArrayFromVector({0, 1, 2}),
     Int64ArrayFromVector({100000, 100001, 100002}),
     Int32ArrayFromVector({1, 0, 2}),
     StringArrayFromVector({"turn_left", "straight", "turn_right"}),
     Int64ListArrayFromVectors({{0}, {2}, {0, 1}}),
     Int64ListArrayFromVectors({{1}, {0}, {1}}),
     BoolArrayFromVector({1, 0, 0})});
auto estats = writer->WriteEdgeType("lane_link_lane", link_table).ValueOrDie();
// link_id 100000..100002 are contiguous but out of CSR order -> dense index auto-selected
writer->Close().ok();  // metadata is only persisted here
```

### Reading

```cpp
auto reader = GraphReader::Open("data/hdmap").ValueOrDie();

// 1) Point query by link_id, reading only the specified columns from the
//    identity and lane_context property groups.
auto link = reader->ReadLink(
    "lane_link_lane", 100001,
    /*groups=*/{"identity", "lane_context"},
    /*columns=*/{"action", "action_label", "fg_lane_ids"}).ValueOrDie();

// 2) CSR adjacency traversal by source vertex (lane).
auto out_links = reader->GetOutEdges(
    "lane_link_lane", /*src_vertex=*/0,
    /*groups=*/{"identity"}, /*columns=*/{"action_label"}).ValueOrDie();

// 3) Locate only, without reading data.
auto loc = reader->LocateByEdgeId("lane_link_lane", 100001).ValueOrDie();
// loc.vertex_chunk / loc.edge_chunk / loc.row_in_chunk / loc.csr_ordinal

// 4) Raw property-group chunk read (vertex / edge).
auto lanes = reader->ReadVertexPropertyGroup("lane", "identity", /*chunk=*/0).ValueOrDie();
```

For more details (file layout, column names, index rules, read semantics and limitations),
see [docs/format-spec.md](docs/format-spec.md).

## Directory Layout

```
include/linkgar/
  yaml.h        lightweight YAML DOM / parsing / output
  types.h       GraphAr type name <-> Arrow DataType
  metadata.h    GraphInfo / VertexInfo / EdgeInfo / x_linkgar model & validation
  arrow_util.h  Arrow array/table builder helpers
  writer.h      GraphWriter / WriteOptions / WriteStats
  reader.h      GraphReader / OpenOptions / LinkLocation
src/            corresponding implementations
tests/          test_linkgar.cc
tools/          hdmap_demo.cc
docs/           format-spec.md
```

## Design Notes

- **Why put properties on edges**: in lightweight HD maps, a link is the minimal unit of
  decision/planning query. Storing `action`, foreground/background lanes, and geometry directly
  as edge properties means `ReadLink(link_id)` obtains the complete business object in one
  lookup, without further vertex-side table joins. Vertices retain only the lane's own sparse
  attributes, reducing duplication and memory amplification.
- **Property-group isolation**: `identity` (small, high-frequency fields), `lane_context`
  (topological relations), and `geometry` (large lists) are stored separately; reading only
  `action` never touches geometry data.
- **Arrow IPC mirror trade-off**: Parquet guarantees long-term storage and cross-language
  compatibility; the 64-byte-aligned Arrow IPC mirror serves online queries via mmap
  zero-copy, with memory-pool usage close to 0. The mirror is optional (`write_arrow_cache=false`)
  or partially missing (per-file fallback to Parquet).
- **Adaptive indexing**: `identity` costs zero, `dense` costs 4B/edge, `sorted` costs 16B/edge;
  the writer auto-selects and records it in metadata, while the reader needs no knowledge of
  the selection logic — access is unified via `LocateByEdgeId` / `ReadLink`.
