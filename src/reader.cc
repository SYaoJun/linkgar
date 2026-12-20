#include "linkgar/reader.h"

#include <algorithm>
#include <filesystem>
#include <list>
#include <set>
#include <unordered_map>
#include <utility>

#include <arrow/api.h>
#include <arrow/array/util.h>
#include <arrow/io/file.h>
#include <arrow/ipc/reader.h>
#include <parquet/arrow/reader.h>

#include "linkgar/types.h"

namespace linkgar {

namespace fs = std::filesystem;

namespace {

bool FileExists(const std::string& path) {
  std::error_code ec;
  return fs::exists(path, ec);
}

}  // namespace

struct GraphReader::Impl {
  struct GroupSelection {
    const PropertyGroup* group = nullptr;
    std::vector<std::string> columns;
  };

  struct IndexState {
    bool loaded = false;
    EdgeIndexSpec spec;
    // vchunk_prefix[i] = number of edges in vertex chunks [0, i);
    // vchunk_prefix.size() = num_vertex_chunks + 1.
    std::vector<int64_t> vchunk_prefix;
    std::shared_ptr<arrow::Array> dense_rows;      // int32/int64, length count
    std::shared_ptr<arrow::Array> sorted_ids;      // int64, sorted ascending
    std::shared_ptr<arrow::Array> sorted_ordinals; // int64
  };

  std::string dataset_dir;
  std::string data_dir;
  std::string arrow_cache_root;
  GraphInfo info;
  OpenOptions options;
  std::unordered_map<std::string, std::unique_ptr<IndexState>> index_states;

  struct CachedTable {
    std::shared_ptr<arrow::Table> table;
    std::list<std::string>::iterator lru_it;
  };
  // LRU cache of mmap-backed Arrow IPC chunk tables (keyed by arrow rel path).
  mutable std::list<std::string> chunk_cache_lru;  // front = most recent
  mutable std::unordered_map<std::string, CachedTable> chunk_cache;

  std::shared_ptr<arrow::Table> LookupChunkCache(const std::string& key) const {
    auto it = chunk_cache.find(key);
    if (it == chunk_cache.end()) return nullptr;
    chunk_cache_lru.splice(chunk_cache_lru.begin(), chunk_cache_lru,
                           it->second.lru_it);
    return it->second.table;
  }

  void InsertChunkCache(const std::string& key,
                        const std::shared_ptr<arrow::Table>& table) const {
    if (options.arrow_table_cache_size <= 0) return;
    auto found = chunk_cache.find(key);
    if (found != chunk_cache.end()) {
      found->second.table = table;
      chunk_cache_lru.splice(chunk_cache_lru.begin(), chunk_cache_lru,
                             found->second.lru_it);
      return;
    }
    chunk_cache_lru.push_front(key);
    chunk_cache.emplace(key, CachedTable{table, chunk_cache_lru.begin()});
    while (static_cast<int64_t>(chunk_cache.size()) > options.arrow_table_cache_size) {
      const std::string victim = chunk_cache_lru.back();
      chunk_cache_lru.pop_back();
      chunk_cache.erase(victim);
    }
  }

  const VertexInfo* GetVertexInfo(const std::string& vertex_type) const {
    const VertexInfo* vi = info.FindVertex(vertex_type);
    if (vi == nullptr) {
      return nullptr;
    }
    return vi;
  }

  const EdgeInfo* GetEdgeInfo(const std::string& edge_type) const {
    const EdgeInfo* ei = info.FindEdge(edge_type);
    return ei;
  }

  arrow::Result<std::shared_ptr<arrow::Table>> ReadParquetTable(
      const std::string& path) const {
    ARROW_ASSIGN_OR_RAISE(auto input, arrow::io::ReadableFile::Open(path));
    ARROW_ASSIGN_OR_RAISE(auto reader,
                          parquet::arrow::OpenFile(input, arrow::default_memory_pool()));
    return reader->ReadTable();
  }

  arrow::Result<std::shared_ptr<arrow::Table>> ReadArrowIpcTable(
      const std::string& path) const {
    ARROW_ASSIGN_OR_RAISE(
        auto file, arrow::io::MemoryMappedFile::Open(path, arrow::io::FileMode::READ));
    ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchFileReader::Open(file));
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    const int num_batches = reader->num_record_batches();
    batches.reserve(static_cast<size_t>(num_batches));
    for (int i = 0; i < num_batches; ++i) {
      ARROW_ASSIGN_OR_RAISE(auto batch, reader->ReadRecordBatch(i));
      batches.push_back(std::move(batch));
    }
    return arrow::Table::FromRecordBatches(reader->schema(), batches);
  }

  arrow::Result<std::shared_ptr<arrow::Table>> SelectColumns(
      const std::shared_ptr<arrow::Table>& table,
      const std::vector<std::string>& columns) const {
    if (columns.empty()) return table;
    std::vector<int> indices;
    indices.reserve(columns.size());
    for (const auto& name : columns) {
      const int index = table->schema()->GetFieldIndex(name);
      if (index < 0) {
        return arrow::Status::Invalid("Column '", name, "' not found in chunk table");
      }
      indices.push_back(index);
    }
    return table->SelectColumns(indices);
  }

  // Reads a canonical chunk either from the Arrow IPC mmap mirror or Parquet.
  // `rel_path` is relative to the graph data prefix.
  arrow::Result<std::shared_ptr<arrow::Table>> ReadChunkInternal(
      const std::string& rel_path, const std::vector<std::string>& columns) const {
    if (options.prefer_arrow_cache && !arrow_cache_root.empty()) {
      const std::string arrow_rel =
          EnsureTrailingSlash(arrow_cache_root) + rel_path + ".arrow";
      const std::string arrow_path = JoinPath(data_dir, arrow_rel);
      auto cached = LookupChunkCache(arrow_rel);
      if (cached == nullptr && FileExists(arrow_path)) {
        ARROW_ASSIGN_OR_RAISE(cached, ReadArrowIpcTable(arrow_path));
        InsertChunkCache(arrow_rel, cached);
      }
      if (cached != nullptr) {
        if (!columns.empty()) {
          ARROW_ASSIGN_OR_RAISE(cached, SelectColumns(cached, columns));
        }
        return cached;
      }
    }
    const std::string parquet_path = JoinPath(data_dir, rel_path);
    ARROW_ASSIGN_OR_RAISE(auto table, ReadParquetTable(parquet_path));
    if (!columns.empty()) {
      ARROW_ASSIGN_OR_RAISE(table, SelectColumns(table, columns));
    }
    return table;
  }

  arrow::Result<int64_t> VertexCountInternal(const VertexInfo& vi) const {
    return ReadRawInt64File(JoinPath(data_dir, vi.VertexCountPath()));
  }

  arrow::Result<std::vector<int64_t>> EdgeCountsInternal(const EdgeInfo& ei) const {
    const VertexInfo* src_vi = info.FindVertex(ei.src_type);
    if (src_vi == nullptr) {
      return arrow::Status::Invalid("Unknown src vertex type '", ei.src_type, "'");
    }
    ARROW_ASSIGN_OR_RAISE(const int64_t src_vertices, VertexCountInternal(*src_vi));
    const int64_t num_vchunks =
        src_vertices == 0 ? 0 : (src_vertices + ei.src_chunk_size - 1) / ei.src_chunk_size;
    std::vector<int64_t> counts(static_cast<size_t>(num_vchunks), 0);
    for (int64_t vc = 0; vc < num_vchunks; ++vc) {
      ARROW_ASSIGN_OR_RAISE(
          counts[static_cast<size_t>(vc)],
          ReadRawInt64File(JoinPath(data_dir, ei.EdgeCountPath(vc))));
      if (counts[static_cast<size_t>(vc)] < 0) {
        return arrow::Status::Invalid("Negative edge_count for vertex chunk ", vc);
      }
    }
    return counts;
  }

  arrow::Result<std::vector<GroupSelection>> SelectGroups(
      const EdgeInfo& ei, const std::vector<std::string>& groups,
      const std::vector<std::string>& columns) const {
    std::set<std::string> requested_groups;
    for (const auto& group : groups) {
      requested_groups.insert(StripTrailingSlash(group));
    }
    if (!groups.empty()) {
      for (const auto& name : requested_groups) {
        if (ei.FindPropertyGroup(name) == nullptr) {
          return arrow::Status::Invalid("Edge '", ei.edge_type,
                                        "' has no property group named '", name, "'");
        }
      }
    }
    std::set<std::string> requested_columns(columns.begin(), columns.end());
    std::set<std::string> found_columns;
    std::vector<GroupSelection> selections;
    for (const auto& group : ei.property_groups) {
      const std::string group_name = StripTrailingSlash(group.prefix);
      if (!requested_groups.empty() && requested_groups.count(group_name) == 0) {
        continue;
      }
      GroupSelection selection;
      selection.group = &group;
      for (const auto& property : group.properties) {
        if (requested_columns.empty() ||
            requested_columns.count(property.name) > 0) {
          selection.columns.push_back(property.name);
          found_columns.insert(property.name);
        }
      }
      if (!selection.columns.empty()) {
        selections.push_back(std::move(selection));
      }
    }
    for (const auto& column : columns) {
      if (found_columns.count(column) == 0) {
        return arrow::Status::Invalid(
            "Column '", column,
            "' does not exist in the selected property groups of edge '", ei.edge_type,
            "'");
      }
    }
    return selections;
  }

  arrow::Result<std::shared_ptr<arrow::Table>> MakeEmptyEdgeTable(
      const EdgeInfo& ei, const std::vector<GroupSelection>& selections,
      bool include_endpoints) const {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    if (include_endpoints) {
      ARROW_ASSIGN_OR_RAISE(auto empty_int64, arrow::MakeEmptyArray(arrow::int64()));
      fields.push_back(arrow::field("src", arrow::int64()));
      arrays.push_back(empty_int64);
      fields.push_back(arrow::field("dst", arrow::int64()));
      arrays.push_back(empty_int64);
    }
    for (const auto& selection : selections) {
      for (const auto& column : selection.columns) {
        const Property* property = ei.FindProperty(column);
        if (property == nullptr) {
          return arrow::Status::Invalid("Unknown property '", column, "'");
        }
        ARROW_ASSIGN_OR_RAISE(auto type, DataTypeFromName(property->data_type));
        ARROW_ASSIGN_OR_RAISE(auto empty, arrow::MakeEmptyArray(type));
        fields.push_back(arrow::field(column, type));
        arrays.push_back(empty);
      }
    }
    return arrow::Table::Make(std::make_shared<arrow::Schema>(std::move(fields)),
                              arrays);
  }

  // Reads a contiguous row range of one (vertex_chunk, edge_chunk) as a single
  // horizontally combined table: optional src/dst + selected property columns.
  arrow::Result<std::shared_ptr<arrow::Table>> ReadEdgeRowRange(
      const EdgeInfo& ei, int64_t vertex_chunk, int64_t edge_chunk,
      int64_t row_start, int64_t length, const std::vector<GroupSelection>& selections,
      bool include_endpoints) const {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    if (include_endpoints) {
      ARROW_ASSIGN_OR_RAISE(
          auto adj, ReadChunkInternal(ei.AdjListChunkPath(vertex_chunk, edge_chunk),
                                      {"_graphArSrcIndex", "_graphArDstIndex"}));
      if (adj->num_rows() < row_start + length) {
        return arrow::Status::Invalid("Adjacency chunk has fewer rows than expected");
      }
      auto src_col = adj->GetColumnByName("_graphArSrcIndex");
      auto dst_col = adj->GetColumnByName("_graphArDstIndex");
      fields.push_back(arrow::field("src", arrow::int64()));
      arrays.push_back(src_col->chunk(0)->Slice(row_start, length));
      fields.push_back(arrow::field("dst", arrow::int64()));
      arrays.push_back(dst_col->chunk(0)->Slice(row_start, length));
    }
    for (const auto& selection : selections) {
      const std::string rel_path =
          ei.PropertyGroupChunkPath(*selection.group, vertex_chunk, edge_chunk);
      ARROW_ASSIGN_OR_RAISE(auto chunk, ReadChunkInternal(rel_path, selection.columns));
      ARROW_ASSIGN_OR_RAISE(auto combined, chunk->CombineChunks());
      if (combined->num_rows() < row_start + length) {
        return arrow::Status::Invalid("Property group chunk '",
                                      selection.group->prefix,
                                      "' has fewer rows than expected");
      }
      for (const auto& column : selection.columns) {
        auto chunked = combined->GetColumnByName(column);
        if (chunked == nullptr) {
          return arrow::Status::Invalid("Column '", column,
                                        "' missing from property group chunk");
        }
        auto array = chunked->chunk(0);
        fields.push_back(arrow::field(column, array->type()));
        arrays.push_back(array->Slice(row_start, length));
      }
    }
    return arrow::Table::Make(std::make_shared<arrow::Schema>(std::move(fields)),
                              arrays);
  }

  arrow::Result<IndexState*> GetIndexState(const EdgeInfo& ei) {
    const std::string key = ei.FileStem();
    auto found = index_states.find(key);
    if (found != index_states.end()) {
      return found->second.get();
    }
    if (!ei.x_linkgar.edge_primary || ei.x_linkgar.index.mode.empty()) {
      return arrow::Status::Invalid("Edge '", ei.edge_type,
                                    "' has no edge_id index (edge_primary/index missing)");
    }
    auto state = std::make_unique<IndexState>();
    state->spec = ei.x_linkgar.index;
    ARROW_ASSIGN_OR_RAISE(auto edge_counts, EdgeCountsInternal(ei));
    state->vchunk_prefix.assign(edge_counts.size() + 1, 0);
    for (size_t i = 0; i < edge_counts.size(); ++i) {
      state->vchunk_prefix[i + 1] = state->vchunk_prefix[i] + edge_counts[i];
    }
    if (state->vchunk_prefix.back() != state->spec.count) {
      return arrow::Status::Invalid(
          "Edge '", ei.edge_type, "' index count ", state->spec.count,
          " does not match chunk edge total ", state->vchunk_prefix.back());
    }
    if (state->spec.mode == "dense") {
      ARROW_ASSIGN_OR_RAISE(auto table,
                            ReadArrowIpcTable(JoinPath(data_dir, state->spec.path)));
      auto column = table->GetColumnByName("row");
      if (column == nullptr || column->length() != state->spec.count) {
        return arrow::Status::Invalid("Dense edge index '", state->spec.path,
                                      "' is malformed");
      }
      if (column->num_chunks() == 0) {
        return arrow::Status::Invalid("Dense edge index '", state->spec.path,
                                      "' has no data");
      }
      auto array = column->chunk(0);
      if (array->type()->id() != arrow::Type::INT32 &&
          array->type()->id() != arrow::Type::INT64) {
        return arrow::Status::Invalid("Dense edge index 'row' column must be int32/int64");
      }
      state->dense_rows = array;
    } else if (state->spec.mode == "sorted") {
      ARROW_ASSIGN_OR_RAISE(auto table,
                            ReadArrowIpcTable(JoinPath(data_dir, state->spec.path)));
      auto ids = table->GetColumnByName("id");
      auto ordinals = table->GetColumnByName("ordinal");
      if (ids == nullptr || ordinals == nullptr ||
          ids->length() != state->spec.count ||
          ordinals->length() != state->spec.count ||
          ids->num_chunks() == 0 || ordinals->num_chunks() == 0 ||
          ids->type()->id() != arrow::Type::INT64 ||
          ordinals->type()->id() != arrow::Type::INT64) {
        return arrow::Status::Invalid("Sorted edge index '", state->spec.path,
                                      "' is malformed");
      }
      state->sorted_ids = ids->chunk(0);
      state->sorted_ordinals = ordinals->chunk(0);
    } else if (state->spec.mode != "identity") {
      return arrow::Status::Invalid("Unsupported edge index mode '", state->spec.mode,
                                    "'");
    }
    IndexState* raw = state.get();
    index_states.emplace(key, std::move(state));
    return raw;
  }

  arrow::Result<LinkLocation> Locate(const EdgeInfo& ei, int64_t edge_id) {
    ARROW_ASSIGN_OR_RAISE(IndexState* state, GetIndexState(ei));
    const EdgeIndexSpec& spec = state->spec;
    int64_t ordinal = -1;
    if (spec.mode == "identity" || spec.mode == "dense") {
      const __int128 offset = static_cast<__int128>(edge_id) - spec.base_id;
      if (offset < 0 || offset >= spec.count) {
        return arrow::Status::KeyError("edge_id ", edge_id, " not found in edge '",
                                       ei.edge_type, "'");
      }
      const int64_t index = static_cast<int64_t>(offset);
      if (spec.mode == "identity") {
        ordinal = index;
      } else if (state->dense_rows->type()->id() == arrow::Type::INT32) {
        ordinal = static_cast<const arrow::Int32Array&>(*state->dense_rows).Value(index);
      } else {
        ordinal = static_cast<const arrow::Int64Array&>(*state->dense_rows).Value(index);
      }
    } else {
      if (spec.count == 0) {
        return arrow::Status::KeyError("edge_id ", edge_id, " not found in edge '",
                                       ei.edge_type, "'");
      }
      const auto& ids = static_cast<const arrow::Int64Array&>(*state->sorted_ids);
      int64_t lo = 0;
      int64_t hi = spec.count;
      while (lo < hi) {
        const int64_t mid = lo + (hi - lo) / 2;
        const int64_t value = ids.Value(mid);
        if (value < edge_id) {
          lo = mid + 1;
        } else if (value > edge_id) {
          hi = mid;
        } else {
          ordinal =
              static_cast<const arrow::Int64Array&>(*state->sorted_ordinals).Value(mid);
          lo = hi = mid;
          break;
        }
      }
      if (ordinal < 0) {
        return arrow::Status::KeyError("edge_id ", edge_id, " not found in edge '",
                                       ei.edge_type, "'");
      }
    }
    const auto& prefix = state->vchunk_prefix;
    const auto upper = std::upper_bound(prefix.begin(), prefix.end(), ordinal);
    if (upper == prefix.begin() || upper == prefix.end()) {
      return arrow::Status::Invalid("edge ordinal ", ordinal,
                                    " out of range for edge '", ei.edge_type, "'");
    }
    const int64_t vc = static_cast<int64_t>(upper - prefix.begin()) - 1;
    const int64_t local = ordinal - prefix[static_cast<size_t>(vc)];
    LinkLocation location;
    location.vertex_chunk = vc;
    location.edge_chunk = local / ei.chunk_size;
    location.row_in_chunk = local % ei.chunk_size;
    location.csr_ordinal = ordinal;
    return location;
  }

  arrow::Result<std::shared_ptr<arrow::Table>> ReadLink(
      const std::string& edge_type, int64_t edge_id,
      const std::vector<std::string>& groups, const std::vector<std::string>& columns,
      bool include_endpoints) {
    const EdgeInfo* ei = GetEdgeInfo(edge_type);
    if (ei == nullptr) {
      return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
    }
    ARROW_ASSIGN_OR_RAISE(auto selections, SelectGroups(*ei, groups, columns));
    ARROW_ASSIGN_OR_RAISE(LinkLocation location, Locate(*ei, edge_id));
    return ReadEdgeRowRange(*ei, location.vertex_chunk, location.edge_chunk,
                            location.row_in_chunk, 1, selections, include_endpoints);
  }

  arrow::Result<std::shared_ptr<arrow::Table>> GetOutEdges(
      const std::string& edge_type, int64_t src_vertex,
      const std::vector<std::string>& groups, const std::vector<std::string>& columns,
      bool include_endpoints) {
    const EdgeInfo* ei = GetEdgeInfo(edge_type);
    if (ei == nullptr) {
      return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
    }
    if (src_vertex < 0) {
      return arrow::Status::Invalid("src_vertex must be >= 0");
    }
    ARROW_ASSIGN_OR_RAISE(auto selections, SelectGroups(*ei, groups, columns));
    const int64_t vc = src_vertex / ei->src_chunk_size;
    const int64_t local = src_vertex % ei->src_chunk_size;
    ARROW_ASSIGN_OR_RAISE(auto offsets, ReadOffsetsInternal(*ei, vc));
    if (local + 1 >= static_cast<int64_t>(offsets.size())) {
      return arrow::Status::Invalid("src_vertex ", src_vertex,
                                    " is out of range for edge '", edge_type, "'");
    }
    const int64_t begin = offsets[static_cast<size_t>(local)];
    const int64_t end = offsets[static_cast<size_t>(local) + 1];
    if (begin < 0 || end < begin) {
      return arrow::Status::Invalid("Invalid CSR offsets for vertex chunk ", vc);
    }
    if (begin == end) {
      return MakeEmptyEdgeTable(*ei, selections, include_endpoints);
    }
    const int64_t chunk_size = ei->chunk_size;
    const int64_t first_chunk = begin / chunk_size;
    const int64_t last_chunk = (end - 1) / chunk_size;
    std::vector<std::shared_ptr<arrow::Table>> pieces;
    for (int64_t ec = first_chunk; ec <= last_chunk; ++ec) {
      const int64_t chunk_base = ec * chunk_size;
      const int64_t lo = std::max(begin, chunk_base);
      const int64_t hi = std::min(end, chunk_base + chunk_size);
      ARROW_ASSIGN_OR_RAISE(
          auto piece,
          ReadEdgeRowRange(*ei, vc, ec, lo - chunk_base, hi - lo, selections,
                           include_endpoints));
      pieces.push_back(std::move(piece));
    }
    if (pieces.size() == 1) return pieces[0];
    return arrow::ConcatenateTables(pieces);
  }

  arrow::Result<std::vector<int64_t>> ReadOffsetsInternal(const EdgeInfo& ei,
                                                          int64_t vertex_chunk) const {
    ARROW_ASSIGN_OR_RAISE(
        auto table,
        ReadChunkInternal(ei.OffsetChunkPath(vertex_chunk), {"_graphArOffset"}));
    ARROW_ASSIGN_OR_RAISE(auto combined, table->CombineChunks());
    if (combined->num_columns() != 1) {
      return arrow::Status::Invalid("Offset chunk must contain one column");
    }
    auto array = combined->column(0)->chunk(0);
    if (array->type()->id() != arrow::Type::INT64) {
      return arrow::Status::Invalid("Offset column must be int64");
    }
    const auto& int_array = static_cast<const arrow::Int64Array&>(*array);
    std::vector<int64_t> offsets(static_cast<size_t>(int_array.length()));
    for (int64_t i = 0; i < int_array.length(); ++i) {
      offsets[static_cast<size_t>(i)] = int_array.Value(i);
    }
    return offsets;
  }
};

GraphReader::GraphReader(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
GraphReader::~GraphReader() = default;

arrow::Result<std::unique_ptr<GraphReader>> GraphReader::Open(
    const std::string& dataset_dir_or_file, OpenOptions options) {
  ARROW_ASSIGN_OR_RAISE(const std::string graph_file,
                        FindGraphMetadataFile(dataset_dir_or_file));
  std::string dataset_dir = fs::path(graph_file).parent_path().string();
  if (dataset_dir.empty()) dataset_dir = ".";
  ARROW_ASSIGN_OR_RAISE(GraphInfo info, LoadGraphInfo(graph_file));
  auto impl = std::make_unique<Impl>();
  impl->dataset_dir = dataset_dir;
  impl->data_dir = ResolveDataDir(dataset_dir, info.prefix);
  impl->arrow_cache_root = info.x_linkgar.arrow_cache_root;
  impl->info = std::move(info);
  impl->options = options;
  return std::unique_ptr<GraphReader>(new GraphReader(std::move(impl)));
}

const GraphInfo& GraphReader::info() const { return impl_->info; }
const std::string& GraphReader::dataset_dir() const { return impl_->dataset_dir; }
const std::string& GraphReader::data_dir() const { return impl_->data_dir; }

arrow::Result<int64_t> GraphReader::VertexCount(const std::string& vertex_type) {
  const VertexInfo* vi = impl_->GetVertexInfo(vertex_type);
  if (vi == nullptr) {
    return arrow::Status::KeyError("Unknown vertex type '", vertex_type, "'");
  }
  return impl_->VertexCountInternal(*vi);
}

arrow::Result<std::vector<int64_t>> GraphReader::EdgeCountsPerVertexChunk(
    const std::string& edge_type) {
  const EdgeInfo* ei = impl_->GetEdgeInfo(edge_type);
  if (ei == nullptr) {
    return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
  }
  return impl_->EdgeCountsInternal(*ei);
}

arrow::Result<int64_t> GraphReader::TotalEdges(const std::string& edge_type) {
  ARROW_ASSIGN_OR_RAISE(auto counts, EdgeCountsPerVertexChunk(edge_type));
  int64_t total = 0;
  for (int64_t c : counts) total += c;
  return total;
}

arrow::Result<std::shared_ptr<arrow::Table>> GraphReader::ReadVertexPropertyGroup(
    const std::string& vertex_type, const std::string& group_name, int64_t chunk,
    const std::vector<std::string>& columns) {
  const VertexInfo* vi = impl_->GetVertexInfo(vertex_type);
  if (vi == nullptr) {
    return arrow::Status::KeyError("Unknown vertex type '", vertex_type, "'");
  }
  const PropertyGroup* group = vi->FindPropertyGroup(group_name);
  if (group == nullptr) {
    return arrow::Status::KeyError("Vertex '", vertex_type,
                                   "' has no property group '", group_name, "'");
  }
  if (chunk < 0) return arrow::Status::Invalid("chunk must be >= 0");
  return impl_->ReadChunkInternal(vi->PropertyGroupChunkPath(*group, chunk), columns);
}

arrow::Result<std::shared_ptr<arrow::Table>> GraphReader::ReadAdjListChunk(
    const std::string& edge_type, int64_t vertex_chunk, int64_t edge_chunk,
    const std::vector<std::string>& columns) {
  const EdgeInfo* ei = impl_->GetEdgeInfo(edge_type);
  if (ei == nullptr) {
    return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
  }
  if (vertex_chunk < 0 || edge_chunk < 0) {
    return arrow::Status::Invalid("chunk indices must be >= 0");
  }
  return impl_->ReadChunkInternal(ei->AdjListChunkPath(vertex_chunk, edge_chunk),
                                  columns);
}

arrow::Result<std::shared_ptr<arrow::Table>> GraphReader::ReadEdgePropertyGroup(
    const std::string& edge_type, const std::string& group_name, int64_t vertex_chunk,
    int64_t edge_chunk, const std::vector<std::string>& columns) {
  const EdgeInfo* ei = impl_->GetEdgeInfo(edge_type);
  if (ei == nullptr) {
    return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
  }
  const PropertyGroup* group = ei->FindPropertyGroup(group_name);
  if (group == nullptr) {
    return arrow::Status::KeyError("Edge '", edge_type, "' has no property group '",
                                   group_name, "'");
  }
  if (vertex_chunk < 0 || edge_chunk < 0) {
    return arrow::Status::Invalid("chunk indices must be >= 0");
  }
  return impl_->ReadChunkInternal(
      ei->PropertyGroupChunkPath(*group, vertex_chunk, edge_chunk), columns);
}

arrow::Result<std::vector<int64_t>> GraphReader::ReadOffsets(const std::string& edge_type,
                                                             int64_t vertex_chunk) {
  const EdgeInfo* ei = impl_->GetEdgeInfo(edge_type);
  if (ei == nullptr) {
    return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
  }
  if (vertex_chunk < 0) return arrow::Status::Invalid("vertex_chunk must be >= 0");
  return impl_->ReadOffsetsInternal(*ei, vertex_chunk);
}

arrow::Result<GraphReader::LinkLocation> GraphReader::LocateByEdgeId(
    const std::string& edge_type, int64_t edge_id) {
  const EdgeInfo* ei = impl_->GetEdgeInfo(edge_type);
  if (ei == nullptr) {
    return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
  }
  return impl_->Locate(*ei, edge_id);
}

arrow::Result<std::shared_ptr<arrow::Table>> GraphReader::ReadLink(
    const std::string& edge_type, int64_t edge_id,
    const std::vector<std::string>& groups, const std::vector<std::string>& columns,
    bool include_endpoints) {
  return impl_->ReadLink(edge_type, edge_id, groups, columns, include_endpoints);
}

arrow::Result<std::shared_ptr<arrow::Table>> GraphReader::GetOutEdges(
    const std::string& edge_type, int64_t src_vertex,
    const std::vector<std::string>& groups, const std::vector<std::string>& columns,
    bool include_endpoints) {
  return impl_->GetOutEdges(edge_type, src_vertex, groups, columns, include_endpoints);
}

}  // namespace linkgar
