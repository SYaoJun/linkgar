#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/table.h>

#include "linkgar/metadata.h"

namespace linkgar {

struct OpenOptions {
  // Use the Arrow IPC mmap mirror when it exists, falling back to Parquet
  // otherwise. Set to false to force the canonical Parquet path.
  bool prefer_arrow_cache = true;
  // Maximum number of mmap-backed Arrow IPC chunk tables kept in a small LRU
  // cache so repeated point / adjacency queries skip mmap + footer parsing.
  // Cached tables are zero-copy views over the mapped files. 0 disables it.
  int64_t arrow_table_cache_size = 64;
};

class GraphReader {
 public:
  ~GraphReader();

  // Accepts either a dataset directory (containing one *.graph.yml) or the
  // path to a .graph.yml file.
  static arrow::Result<std::unique_ptr<GraphReader>> Open(
      const std::string& dataset_dir_or_file, OpenOptions options = {});

  const GraphInfo& info() const;
  const std::string& dataset_dir() const;
  const std::string& data_dir() const;

  arrow::Result<int64_t> VertexCount(const std::string& vertex_type);
  arrow::Result<std::vector<int64_t>> EdgeCountsPerVertexChunk(
      const std::string& edge_type);
  arrow::Result<int64_t> TotalEdges(const std::string& edge_type);

  // Generic chunk readers. `columns` empty means all columns in the file.
  // Chunks are backed by either mmap'd Arrow IPC or decoded Parquet tables.
  arrow::Result<std::shared_ptr<arrow::Table>> ReadVertexPropertyGroup(
      const std::string& vertex_type, const std::string& group_name, int64_t chunk,
      const std::vector<std::string>& columns = {});
  arrow::Result<std::shared_ptr<arrow::Table>> ReadAdjListChunk(
      const std::string& edge_type, int64_t vertex_chunk, int64_t edge_chunk,
      const std::vector<std::string>& columns = {});
  arrow::Result<std::shared_ptr<arrow::Table>> ReadEdgePropertyGroup(
      const std::string& edge_type, const std::string& group_name, int64_t vertex_chunk,
      int64_t edge_chunk, const std::vector<std::string>& columns = {});
  arrow::Result<std::vector<int64_t>> ReadOffsets(const std::string& edge_type,
                                                  int64_t vertex_chunk);

  struct LinkLocation {
    int64_t vertex_chunk = 0;
    int64_t edge_chunk = 0;
    int64_t row_in_chunk = 0;
    int64_t csr_ordinal = 0;
  };

  // Locate a link by its edge_id primary key. Requires edge types declared with
  // x_linkgar.edge_primary = true and a built index.
  //   identity: O(1), no sidecar file (ordinal = edge_id - base_id)
  //   dense:    O(1), int32 lookup table (4 bytes / edge)
  //   sorted:   O(log E), sorted (id, ordinal) int64 pairs
  arrow::Result<LinkLocation> LocateByEdgeId(const std::string& edge_type,
                                             int64_t edge_id);

  // Reads one link row (endpoints + selected property groups/columns) with a
  // single edge_id lookup. Only the property groups containing the requested
  // columns are touched on disk.
  arrow::Result<std::shared_ptr<arrow::Table>> ReadLink(
      const std::string& edge_type, int64_t edge_id,
      const std::vector<std::string>& groups = {},
      const std::vector<std::string>& columns = {}, bool include_endpoints = true);

  // CSR traversal: reads all outgoing edges of `src_vertex` (src, dst and the
  // selected property groups/columns).
  arrow::Result<std::shared_ptr<arrow::Table>> GetOutEdges(
      const std::string& edge_type, int64_t src_vertex,
      const std::vector<std::string>& groups = {},
      const std::vector<std::string>& columns = {}, bool include_endpoints = true);

 private:
  struct Impl;
  explicit GraphReader(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace linkgar
