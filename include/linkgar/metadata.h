#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <arrow/result.h>
#include <arrow/status.h>

#include "linkgar/yaml.h"

namespace linkgar {

// ---------------------------------------------------------------------------
// Path helpers (POSIX-style relative paths, '/')
// ---------------------------------------------------------------------------
std::string JoinPath(const std::string& a, const std::string& b);
std::string EnsureTrailingSlash(std::string path);
std::string StripTrailingSlash(std::string path);

// ---------------------------------------------------------------------------
// Metadata model (GraphAr v1 compatible superset)
// ---------------------------------------------------------------------------
struct Property {
  std::string name;
  std::string data_type;
  bool is_primary = false;
  bool is_nullable = true;
};

struct PropertyGroup {
  // Directory prefix relative to the owning vertex/edge prefix.
  std::string prefix;
  std::string file_type = "parquet";
  std::vector<Property> properties;
};

struct AdjacentList {
  bool ordered = true;
  // "src" or "dst" (also accepts "source"/"dest" when loading).
  std::string aligned_by = "src";
  std::string file_type = "parquet";
  // Directory prefix relative to the edge prefix. Defaults to the adj list
  // type name (e.g. "ordered_by_source/") when empty.
  std::string prefix;

  bool IsOrderedBySource() const;
  std::string TypeName() const;
};

struct VertexInfo {
  std::string type;
  int64_t chunk_size = 0;
  std::string prefix;
  std::vector<PropertyGroup> property_groups;
  std::string version = "gar/v1";

  std::string PropertyGroupChunkPath(const PropertyGroup& group, int64_t chunk) const;
  std::string VertexCountPath() const;
  std::string DisplayName() const { return type; }

  const PropertyGroup* FindPropertyGroup(const std::string& group_name) const;
  const Property* FindProperty(const std::string& name) const;
};

struct EdgeIndexSpec {
  // "identity" | "dense" | "sorted"
  std::string mode;
  int64_t base_id = 0;
  int64_t count = 0;
  std::string file_type = "arrow";
  // Relative to the graph data prefix. Set for "dense" and "sorted"; empty
  // for "identity" (no sidecar file is needed).
  std::string path;
};

struct EdgeExtra {
  std::string version;
  bool edge_primary = false;
  std::string primary_key;
  EdgeIndexSpec index;
};

struct EdgeInfo {
  std::string src_type;
  std::string edge_type;
  std::string dst_type;
  int64_t chunk_size = 0;
  int64_t src_chunk_size = 0;
  int64_t dst_chunk_size = 0;
  bool directed = true;
  std::string prefix;
  std::vector<AdjacentList> adj_lists;
  std::vector<PropertyGroup> property_groups;
  std::string version = "gar/v1";
  EdgeExtra x_linkgar;

  std::string DisplayName() const;
  std::string FileStem() const { return src_type + "_" + edge_type + "_" + dst_type; }
  const AdjacentList* OrderedBySourceAdj() const;
  // Effective ordered_by_source adj prefix, with a trailing slash.
  std::string AdjPrefix() const;

  std::string AdjListChunkPath(int64_t vertex_chunk, int64_t edge_chunk) const;
  std::string OffsetChunkPath(int64_t vertex_chunk) const;
  std::string PropertyGroupChunkPath(const PropertyGroup& group, int64_t vertex_chunk,
                                     int64_t edge_chunk) const;
  std::string EdgeCountPath(int64_t vertex_chunk) const;
  std::string VertexCountPath() const;

  const PropertyGroup* FindPropertyGroup(const std::string& group_name) const;
  const Property* FindProperty(const std::string& name) const;
};

struct GraphExtra {
  std::string version;
  // Root (relative to the graph data prefix) of the Arrow IPC mmap mirror.
  // Empty means the cache is disabled.
  std::string arrow_cache_root;
};

struct GraphInfo {
  std::string name;
  std::string prefix = "./";
  std::vector<std::string> vertex_files;
  std::vector<std::string> edge_files;
  std::string version = "gar/v1";
  GraphExtra x_linkgar;
  std::vector<VertexInfo> vertices;
  std::vector<EdgeInfo> edges;

  const VertexInfo* FindVertex(const std::string& type) const;
  VertexInfo* FindVertexMutable(const std::string& type);
  const EdgeInfo* FindEdge(const std::string& edge_type) const;
  const EdgeInfo* FindEdge(const std::string& src_type, const std::string& edge_type,
                           const std::string& dst_type) const;
  EdgeInfo* FindEdgeMutable(const std::string& edge_type);
};

// ---------------------------------------------------------------------------
// Validation, parse, dump, and file IO
// ---------------------------------------------------------------------------
arrow::Status ValidateVertexInfo(const VertexInfo& info);
arrow::Status ValidateEdgeInfo(const EdgeInfo& info);
arrow::Status ValidateGraphInfo(const GraphInfo& info);

arrow::Result<VertexInfo> ParseVertexInfoYaml(const std::string& text);
std::string DumpVertexInfoYaml(const VertexInfo& info);
arrow::Result<EdgeInfo> ParseEdgeInfoYaml(const std::string& text);
std::string DumpEdgeInfoYaml(const EdgeInfo& info);
arrow::Result<GraphInfo> ParseGraphInfoYaml(const std::string& text);
std::string DumpGraphInfoYaml(const GraphInfo& info);

// Finds the single *.graph.yml in a dataset directory (or returns the input if
// it already points to a .yml file).
arrow::Result<std::string> FindGraphMetadataFile(const std::string& dataset_dir_or_file);

// Loads <name>.graph.yml plus all referenced vertex/edge YAML files.
arrow::Result<GraphInfo> LoadGraphInfo(const std::string& dataset_dir_or_file);

// Saves <name>.graph.yml and all referenced vertex/edge YAML files under
// dataset_dir (also normalizes vertex_files / edge_files when empty).
arrow::Status SaveGraphMetadata(const std::string& dataset_dir, const GraphInfo& info);

// Small local-filesystem helpers.
std::string ResolveDataDir(const std::string& dataset_dir, const std::string& prefix);
arrow::Status EnsureParentDirectory(const std::string& path);
arrow::Result<std::string> ReadTextFile(const std::string& path);
arrow::Status WriteTextFile(const std::string& path, const std::string& content);
arrow::Result<int64_t> ReadRawInt64File(const std::string& path);
arrow::Status WriteRawInt64File(const std::string& path, int64_t value);

}  // namespace linkgar
