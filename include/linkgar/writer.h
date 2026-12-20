#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/table.h>

#include "linkgar/metadata.h"

namespace linkgar {

struct WriteOptions {
  // Write the canonical Parquet files (always on) plus the Arrow IPC mmap
  // mirror under graph.x_linkgar.arrow_cache_root.
  bool write_arrow_cache = true;
  // Build the edge_id -> CSR row sidecar for edge types with
  // x_linkgar.edge_primary = true.
  bool build_edge_index = true;
  // "lz4" | "zstd" | "snappy" | "none"
  std::string parquet_compression = "lz4";
};

struct WriteStats {
  int64_t num_vertices_or_edges = 0;
  int64_t vertex_chunks = 0;
  int64_t edge_chunks = 0;
  int64_t parquet_files = 0;
  int64_t arrow_files = 0;
  int64_t parquet_bytes = 0;
  int64_t arrow_bytes = 0;
  std::string index_mode;
};

// Writes a GraphAr v1 compatible dataset with the linkgar extension:
//   * canonical Parquet chunks in GraphAr path/column conventions
//   * optional Arrow IPC mirror (64-byte aligned, mmap friendly)
//   * optional edge_id index sidecar (identity / dense / sorted)
class GraphWriter {
 public:
  ~GraphWriter();

  static arrow::Result<std::unique_ptr<GraphWriter>> Create(const std::string& dataset_dir,
                                                            GraphInfo info,
                                                            WriteOptions options = {});

  // `table` is the logical vertex table; row i has internal vertex id i.
  // Columns are the properties declared in the vertex metadata.
  arrow::Result<WriteStats> WriteVertexType(const std::string& vertex_type,
                                            const std::shared_ptr<arrow::Table>& table);

  // `edge_table` is the logical edge table in arbitrary row order. Columns
  // are: "src" (int64), "dst" (int64) and every declared edge property.
  // Rows are stably sorted by src and written in GraphAr CSR chunk layout.
  arrow::Result<WriteStats> WriteEdgeType(const std::string& edge_type,
                                          const std::shared_ptr<arrow::Table>& edge_table);
  arrow::Result<WriteStats> WriteEdgeType(const std::string& edge_type,
                                          const std::shared_ptr<arrow::Table>& edge_table,
                                          int64_t src_vertex_count);

  // Writes <name>.graph.yml, vertex/edge metadata files and marks the writer
  // closed. Metadata is only persisted here so that partially written datasets
  // are never advertised as valid.
  arrow::Status Close();

  const GraphInfo& info() const;
  bool closed() const;

 private:
  struct Impl;
  explicit GraphWriter(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace linkgar
