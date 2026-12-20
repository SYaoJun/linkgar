#include "linkgar/writer.h"

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <numeric>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/io/file.h>
#include <arrow/ipc/writer.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include "linkgar/arrow_util.h"
#include "linkgar/types.h"

namespace linkgar {

namespace fs = std::filesystem;

namespace {

int64_t FileSizeOrZero(const std::string& path) {
  std::error_code ec;
  const auto size = fs::file_size(path, ec);
  return ec ? 0 : static_cast<int64_t>(size);
}

arrow::Status ParseCompression(const std::string& name, parquet::Compression::type* out) {
  if (name == "lz4") {
    *out = parquet::Compression::LZ4;
  } else if (name == "zstd") {
    *out = parquet::Compression::ZSTD;
  } else if (name == "snappy") {
    *out = parquet::Compression::SNAPPY;
  } else if (name == "none") {
    *out = parquet::Compression::UNCOMPRESSED;
  } else {
    return arrow::Status::Invalid("Unsupported parquet compression '", name,
                                  "' (use lz4|zstd|snappy|none)");
  }
  return arrow::Status::OK();
}

arrow::Status WriteParquetFile(const std::string& path,
                               const std::shared_ptr<arrow::Table>& table,
                               const std::string& compression_name) {
  ARROW_RETURN_NOT_OK(EnsureParentDirectory(path));
  ARROW_ASSIGN_OR_RAISE(auto combined, table->CombineChunks());
  const int64_t row_group_size =
      std::max<int64_t>(1, combined->num_rows());
  parquet::Compression::type codec;
  ARROW_RETURN_NOT_OK(ParseCompression(compression_name, &codec));
  parquet::WriterProperties::Builder props_builder;
  props_builder.compression(codec);
  props_builder.enable_dictionary();
  props_builder.enable_statistics();
  auto props = props_builder.build();
  parquet::ArrowWriterProperties::Builder arrow_builder;
  arrow_builder.store_schema();
  auto arrow_props = arrow_builder.build();

  ARROW_ASSIGN_OR_RAISE(auto out, arrow::io::FileOutputStream::Open(path));
  ARROW_RETURN_NOT_OK(parquet::arrow::WriteTable(
      *combined, arrow::default_memory_pool(),
      std::static_pointer_cast<arrow::io::OutputStream>(out), row_group_size, props,
      arrow_props));
  return out->Close();
}

arrow::Status WriteArrowIpcFile(const std::string& path,
                                const std::shared_ptr<arrow::Table>& table) {
  ARROW_RETURN_NOT_OK(EnsureParentDirectory(path));
  ARROW_ASSIGN_OR_RAISE(auto batch, table->CombineChunksToBatch());
  arrow::ipc::IpcWriteOptions options = arrow::ipc::IpcWriteOptions::Defaults();
  // 64-byte alignment keeps every buffer naturally aligned for zero-copy mmap.
  options.alignment = 64;
  ARROW_ASSIGN_OR_RAISE(auto out, arrow::io::FileOutputStream::Open(path));
  ARROW_ASSIGN_OR_RAISE(auto writer,
                        arrow::ipc::MakeFileWriter(out.get(), batch->schema(), options));
  ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
  ARROW_RETURN_NOT_OK(writer->Close());
  return out->Close();
}

int64_t LowerBoundInt64(const arrow::Int64Array& array, int64_t value, int64_t lo,
                        int64_t hi) {
  while (lo < hi) {
    const int64_t mid = lo + (hi - lo) / 2;
    if (array.Value(mid) < value) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

arrow::Status ValidatePropertiesAndColumns(
    const std::shared_ptr<arrow::Table>& combined,
    const std::vector<const Property*>& properties,
    const std::set<std::string>& extra_allowed, const std::string& ctx) {
  const auto& schema = *combined->schema();
  std::set<std::string> declared;
  for (const Property* property : properties) {
    declared.insert(property->name);
    const int index = schema.GetFieldIndex(property->name);
    if (index < 0) {
      return arrow::Status::Invalid(ctx, ": missing property column '", property->name, "'");
    }
    ARROW_ASSIGN_OR_RAISE(const std::string actual,
                          DataTypeName(schema.field(index)->type()));
    if (actual != property->data_type) {
      return arrow::Status::Invalid(ctx, ": property '", property->name, "' expects type ",
                                    property->data_type, " but got ", actual);
    }
  }
  for (int i = 0; i < schema.num_fields(); ++i) {
    const std::string& name = schema.field(i)->name();
    if (declared.count(name) == 0 && extra_allowed.count(name) == 0) {
      return arrow::Status::Invalid(ctx, ": unexpected column '", name, "'");
    }
  }
  return arrow::Status::OK();
}

}  // namespace

struct GraphWriter::Impl {
  std::string dataset_dir;
  std::string data_dir;
  GraphInfo info;
  WriteOptions options;
  std::unordered_map<std::string, int64_t> vertex_counts;
  bool closed = false;

  arrow::Status WriteTableBoth(const std::string& rel_path,
                               const std::shared_ptr<arrow::Table>& table,
                               WriteStats* stats) {
    const std::string parquet_path = JoinPath(data_dir, rel_path);
    ARROW_RETURN_NOT_OK(
        WriteParquetFile(parquet_path, table, options.parquet_compression));
    ++stats->parquet_files;
    stats->parquet_bytes += FileSizeOrZero(parquet_path);

    if (options.write_arrow_cache && !info.x_linkgar.arrow_cache_root.empty()) {
      const std::string arrow_rel = EnsureTrailingSlash(info.x_linkgar.arrow_cache_root) +
                                    rel_path + ".arrow";
      const std::string arrow_path = JoinPath(data_dir, arrow_rel);
      ARROW_RETURN_NOT_OK(WriteArrowIpcFile(arrow_path, table));
      ++stats->arrow_files;
      stats->arrow_bytes += FileSizeOrZero(arrow_path);
    }
    return arrow::Status::OK();
  }

  arrow::Result<WriteStats> WriteVertexType(const std::string& vertex_type,
                                            const std::shared_ptr<arrow::Table>& table) {
    if (closed) return arrow::Status::Invalid("GraphWriter is already closed");
    VertexInfo* vi = info.FindVertexMutable(vertex_type);
    if (vi == nullptr) {
      return arrow::Status::KeyError("Unknown vertex type '", vertex_type, "'");
    }
    ARROW_ASSIGN_OR_RAISE(auto combined, table->CombineChunks());
    std::vector<const Property*> properties;
    for (const auto& group : vi->property_groups) {
      for (const auto& property : group.properties) {
        properties.push_back(&property);
      }
    }
    ARROW_RETURN_NOT_OK(ValidatePropertiesAndColumns(combined, properties, {},
                                                     "vertex '" + vertex_type + "'"));
    const int64_t num_vertices = combined->num_rows();
    const int64_t chunk_size = vi->chunk_size;
    const int64_t num_chunks =
        num_vertices == 0 ? 0 : (num_vertices + chunk_size - 1) / chunk_size;

    WriteStats stats;
    stats.num_vertices_or_edges = num_vertices;
    stats.vertex_chunks = num_chunks;
    for (int64_t chunk = 0; chunk < num_chunks; ++chunk) {
      const int64_t offset = chunk * chunk_size;
      const int64_t length = std::min(chunk_size, num_vertices - offset);
      std::vector<int64_t> vertex_index(static_cast<size_t>(length));
      for (int64_t i = 0; i < length; ++i) vertex_index[i] = offset + i;
      auto vertex_index_array = Int64ArrayFromVector(vertex_index);
      for (const auto& group : vi->property_groups) {
        std::vector<std::string> names;
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        names.emplace_back("_graphArVertexIndex");
        arrays.push_back(vertex_index_array);
        for (const auto& property : group.properties) {
          names.push_back(property.name);
          arrays.push_back(
              combined->GetColumnByName(property.name)->chunk(0)->Slice(offset, length));
        }
        auto chunk_table = MakeTable(names, arrays);
        ARROW_RETURN_NOT_OK(WriteTableBoth(vi->PropertyGroupChunkPath(group, chunk),
                                           chunk_table, &stats));
      }
    }
    ARROW_RETURN_NOT_OK(
        WriteRawInt64File(JoinPath(data_dir, vi->VertexCountPath()), num_vertices));
    vertex_counts[vertex_type] = num_vertices;
    return stats;
  }

  arrow::Result<EdgeIndexSpec> BuildEdgeIndex(
      EdgeInfo* ei, const std::shared_ptr<arrow::Table>& original,
      const std::vector<int64_t>& orig_to_ordinal, WriteStats* stats) {
    const Property* primary = ei->FindProperty(ei->x_linkgar.primary_key);
    if (primary == nullptr) {
      return arrow::Status::Invalid("edge '", ei->DisplayName(), "': primary_key '",
                                    ei->x_linkgar.primary_key, "' not found");
    }
    auto column = original->GetColumnByName(primary->name);
    if (column == nullptr || column->num_chunks() != 1 ||
        column->type()->id() != arrow::Type::INT64) {
      return arrow::Status::Invalid("edge '", ei->DisplayName(),
                                    "': primary key column must be a single int64 chunk");
    }
    auto id_array = std::static_pointer_cast<arrow::Int64Array>(column->chunk(0));
    const int64_t num_edges = original->num_rows();
    EdgeIndexSpec spec;
    spec.file_type = "arrow";
    spec.count = num_edges;
    if (num_edges == 0) {
      spec.mode = "identity";
      spec.base_id = 0;
      return spec;
    }
    if (num_edges > static_cast<int64_t>(std::numeric_limits<int32_t>::max())) {
      return arrow::Status::Invalid(
          "edge '", ei->DisplayName(),
          "': more than 2^31-1 edges are not supported by the linkgar index");
    }
    std::vector<std::pair<int64_t, int64_t>> pairs(static_cast<size_t>(num_edges));
    for (int64_t row = 0; row < num_edges; ++row) {
      if (id_array->IsNull(row)) {
        return arrow::Status::Invalid("edge '", ei->DisplayName(), "': primary key '",
                                      primary->name, "' is null at input row ", row);
      }
      pairs[static_cast<size_t>(row)] = {id_array->Value(row), orig_to_ordinal[row]};
    }
    std::sort(pairs.begin(), pairs.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    for (size_t i = 1; i < pairs.size(); ++i) {
      if (pairs[i].first == pairs[i - 1].first) {
        return arrow::Status::Invalid("edge '", ei->DisplayName(),
                                      "': duplicate primary key value ", pairs[i].first);
      }
    }
    const int64_t min_id = pairs.front().first;
    const int64_t max_id = pairs.back().first;
    const bool dense =
        (static_cast<__int128>(max_id) - static_cast<__int128>(min_id) ==
         static_cast<__int128>(num_edges) - 1);
    const std::string index_rel = EnsureTrailingSlash(ei->prefix) + "index/" +
                                  ei->edge_type + "_index.arrow";
    if (dense) {
      std::vector<int32_t> lookup(static_cast<size_t>(num_edges));
      for (const auto& [id, ordinal] : pairs) {
        lookup[static_cast<size_t>(id - min_id)] = static_cast<int32_t>(ordinal);
      }
      bool identity = true;
      for (int64_t i = 0; i < num_edges; ++i) {
        if (lookup[static_cast<size_t>(i)] != i) {
          identity = false;
          break;
        }
      }
      spec.base_id = min_id;
      if (identity) {
        spec.mode = "identity";
        spec.path.clear();
        return spec;
      }
      auto table = MakeTable({"row"}, {Int32ArrayFromVector(lookup)});
      const std::string path = JoinPath(data_dir, index_rel);
      ARROW_RETURN_NOT_OK(WriteArrowIpcFile(path, table));
      ++stats->arrow_files;
      stats->arrow_bytes += FileSizeOrZero(path);
      spec.mode = "dense";
      spec.path = index_rel;
      return spec;
    }
    std::vector<int64_t> ids(static_cast<size_t>(num_edges));
    std::vector<int64_t> ordinals(static_cast<size_t>(num_edges));
    for (size_t i = 0; i < pairs.size(); ++i) {
      ids[i] = pairs[i].first;
      ordinals[i] = pairs[i].second;
    }
    auto table = MakeTable({"id", "ordinal"},
                           {Int64ArrayFromVector(ids), Int64ArrayFromVector(ordinals)});
    const std::string path = JoinPath(data_dir, index_rel);
    ARROW_RETURN_NOT_OK(WriteArrowIpcFile(path, table));
    ++stats->arrow_files;
    stats->arrow_bytes += FileSizeOrZero(path);
    spec.mode = "sorted";
    spec.path = index_rel;
    return spec;
  }

  arrow::Result<WriteStats> WriteEdgeType(const std::string& edge_type,
                                          const std::shared_ptr<arrow::Table>& edge_table,
                                          int64_t explicit_src_vertex_count) {
    if (closed) return arrow::Status::Invalid("GraphWriter is already closed");
    EdgeInfo* ei = info.FindEdgeMutable(edge_type);
    if (ei == nullptr) {
      return arrow::Status::KeyError("Unknown edge type '", edge_type, "'");
    }
    int64_t src_vertex_count = explicit_src_vertex_count;
    if (src_vertex_count < 0) {
      auto it = vertex_counts.find(ei->src_type);
      if (it == vertex_counts.end()) {
        return arrow::Status::Invalid(
            "src vertex type '", ei->src_type,
            "' has not been written yet; write it first or pass src_vertex_count");
      }
      src_vertex_count = it->second;
    }
    int64_t dst_vertex_count = -1;
    auto dst_it = vertex_counts.find(ei->dst_type);
    if (dst_it != vertex_counts.end()) dst_vertex_count = dst_it->second;

    ARROW_ASSIGN_OR_RAISE(auto combined, edge_table->CombineChunks());
    std::vector<const Property*> properties;
    for (const auto& group : ei->property_groups) {
      for (const auto& property : group.properties) {
        properties.push_back(&property);
      }
    }
    ARROW_RETURN_NOT_OK(ValidatePropertiesAndColumns(combined, properties, {"src", "dst"},
                                                     "edge '" + edge_type + "'"));
    auto src_column = combined->GetColumnByName("src");
    auto dst_column = combined->GetColumnByName("dst");
    if (src_column == nullptr || dst_column == nullptr) {
      return arrow::Status::Invalid("edge '", edge_type,
                                    "': input table must contain 'src' and 'dst' columns");
    }
    if (src_column->type()->id() != arrow::Type::INT64 ||
        dst_column->type()->id() != arrow::Type::INT64) {
      return arrow::Status::Invalid("edge '", edge_type,
                                    "': 'src' and 'dst' must have type int64");
    }
    const int64_t num_edges = combined->num_rows();
    auto src_array = std::static_pointer_cast<arrow::Int64Array>(src_column->chunk(0));
    auto dst_array = std::static_pointer_cast<arrow::Int64Array>(dst_column->chunk(0));
    for (int64_t row = 0; row < num_edges; ++row) {
      if (src_array->IsNull(row) || dst_array->IsNull(row)) {
        return arrow::Status::Invalid("edge '", edge_type,
                                      "': null src/dst at input row ", row);
      }
      const int64_t src = src_array->Value(row);
      const int64_t dst = dst_array->Value(row);
      if (src < 0 || src >= src_vertex_count) {
        return arrow::Status::Invalid("edge '", edge_type, "': src vertex ", src,
                                      " out of range [0,", src_vertex_count, ")");
      }
      if (dst < 0 || (dst_vertex_count >= 0 && dst >= dst_vertex_count)) {
        return arrow::Status::Invalid("edge '", edge_type, "': dst vertex ", dst,
                                      " out of range [0,", dst_vertex_count, ")");
      }
    }

    // Stable CSR ordering by source vertex internal id.
    std::vector<int64_t> order(static_cast<size_t>(num_edges));
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](int64_t a, int64_t b) {
      return src_array->Value(a) < src_array->Value(b);
    });
    std::vector<int64_t> orig_to_ordinal(static_cast<size_t>(num_edges));
    for (int64_t ordinal = 0; ordinal < num_edges; ++ordinal) {
      orig_to_ordinal[static_cast<size_t>(order[static_cast<size_t>(ordinal)])] = ordinal;
    }
    auto order_array = Int64ArrayFromVector(order);
    std::vector<std::shared_ptr<arrow::Array>> sorted_arrays;
    sorted_arrays.reserve(combined->num_columns());
    for (int column_index = 0; column_index < combined->num_columns(); ++column_index) {
      ARROW_ASSIGN_OR_RAISE(
          arrow::Datum sorted_datum,
          arrow::compute::Take(*combined->column(column_index)->chunk(0), *order_array,
                               arrow::compute::TakeOptions::Defaults()));
      sorted_arrays.push_back(sorted_datum.make_array());
    }
    auto sorted_table = arrow::Table::Make(combined->schema(), sorted_arrays);
    auto sorted_src =
        std::static_pointer_cast<arrow::Int64Array>(sorted_table->GetColumnByName("src")->chunk(0));
    auto sorted_dst =
        std::static_pointer_cast<arrow::Int64Array>(sorted_table->GetColumnByName("dst")->chunk(0));

    const int64_t vertex_chunk_size = ei->src_chunk_size;
    const int64_t edge_chunk_size = ei->chunk_size;
    const int64_t num_vchunks =
        src_vertex_count == 0 ? 0 : (src_vertex_count + vertex_chunk_size - 1) / vertex_chunk_size;

    WriteStats stats;
    stats.num_vertices_or_edges = num_edges;
    for (int64_t vc = 0; vc < num_vchunks; ++vc) {
      const int64_t vertex_begin = vc * vertex_chunk_size;
      const int64_t vertex_end = std::min(src_vertex_count, vertex_begin + vertex_chunk_size);
      const int64_t local_num_vertices = vertex_end - vertex_begin;
      const int64_t row_begin = LowerBoundInt64(*sorted_src, vertex_begin, 0, num_edges);
      const int64_t row_end = LowerBoundInt64(*sorted_src, vertex_end, row_begin, num_edges);
      const int64_t edge_count = row_end - row_begin;

      std::vector<int64_t> offsets(static_cast<size_t>(local_num_vertices) + 1, 0);
      for (int64_t row = row_begin; row < row_end; ++row) {
        const int64_t local = sorted_src->Value(row) - vertex_begin;
        offsets[static_cast<size_t>(local) + 1] += 1;
      }
      for (int64_t i = 0; i < local_num_vertices; ++i) {
        offsets[static_cast<size_t>(i) + 1] += offsets[static_cast<size_t>(i)];
      }
      auto offsets_table = MakeTable({"_graphArOffset"}, {Int64ArrayFromVector(offsets)});
      ARROW_RETURN_NOT_OK(
          WriteTableBoth(ei->OffsetChunkPath(vc), offsets_table, &stats));
      ARROW_RETURN_NOT_OK(
          WriteRawInt64File(JoinPath(data_dir, ei->EdgeCountPath(vc)), edge_count));

      int64_t num_edge_chunks =
          edge_count == 0 ? 0 : (edge_count + edge_chunk_size - 1) / edge_chunk_size;
      for (int64_t ec = 0; ec < num_edge_chunks; ++ec) {
        const int64_t local_start = ec * edge_chunk_size;
        const int64_t length = std::min(edge_chunk_size, edge_count - local_start);
        const int64_t row_start = row_begin + local_start;
        auto adj_table = MakeTable(
            {"_graphArSrcIndex", "_graphArDstIndex"},
            {sorted_src->Slice(row_start, length), sorted_dst->Slice(row_start, length)});
        ARROW_RETURN_NOT_OK(
            WriteTableBoth(ei->AdjListChunkPath(vc, ec), adj_table, &stats));
        for (const auto& group : ei->property_groups) {
          std::vector<std::string> names;
          std::vector<std::shared_ptr<arrow::Array>> arrays;
          for (const auto& property : group.properties) {
            names.push_back(property.name);
            arrays.push_back(sorted_table->GetColumnByName(property.name)
                                 ->chunk(0)
                                 ->Slice(row_start, length));
          }
          auto group_table = MakeTable(names, arrays);
          ARROW_RETURN_NOT_OK(WriteTableBoth(ei->PropertyGroupChunkPath(group, vc, ec),
                                             group_table, &stats));
        }
        ++stats.edge_chunks;
      }
    }
    ARROW_RETURN_NOT_OK(
        WriteRawInt64File(JoinPath(data_dir, ei->VertexCountPath()), src_vertex_count));

    if (ei->x_linkgar.edge_primary && options.build_edge_index) {
      ARROW_ASSIGN_OR_RAISE(
          EdgeIndexSpec spec,
          BuildEdgeIndex(ei, combined, orig_to_ordinal, &stats));
      ei->x_linkgar.index = spec;
      if (ei->x_linkgar.version.empty()) ei->x_linkgar.version = "linkgar/v1";
      stats.index_mode = spec.mode;
    } else {
      stats.index_mode = "none";
      if (ei->x_linkgar.edge_primary) ei->x_linkgar.index = EdgeIndexSpec{};
    }
    return stats;
  }

  arrow::Status Close() {
    if (closed) return arrow::Status::OK();
    ARROW_RETURN_NOT_OK(ValidateGraphInfo(info));
    ARROW_RETURN_NOT_OK(SaveGraphMetadata(dataset_dir, info));
    closed = true;
    return arrow::Status::OK();
  }
};

GraphWriter::GraphWriter(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
GraphWriter::~GraphWriter() = default;

arrow::Result<std::unique_ptr<GraphWriter>> GraphWriter::Create(const std::string& dataset_dir,
                                                                GraphInfo info,
                                                                WriteOptions options) {
  ARROW_RETURN_NOT_OK(ValidateGraphInfo(info));
  parquet::Compression::type codec;
  ARROW_RETURN_NOT_OK(ParseCompression(options.parquet_compression, &codec));
  if (info.x_linkgar.version.empty()) info.x_linkgar.version = "linkgar/v1";
  if (options.write_arrow_cache) {
    if (info.x_linkgar.arrow_cache_root.empty()) {
      info.x_linkgar.arrow_cache_root = "arrow/";
    }
  } else {
    info.x_linkgar.arrow_cache_root.clear();
  }
  for (auto& edge : info.edges) {
    if (edge.x_linkgar.edge_primary && edge.x_linkgar.version.empty()) {
      edge.x_linkgar.version = "linkgar/v1";
    }
  }
  std::error_code ec;
  fs::create_directories(dataset_dir, ec);
  if (ec) {
    return arrow::Status::IOError("Failed to create dataset directory '", dataset_dir,
                                  "': ", ec.message());
  }
  const std::string data_dir = ResolveDataDir(dataset_dir, info.prefix);
  fs::create_directories(data_dir, ec);
  if (ec) {
    return arrow::Status::IOError("Failed to create data directory '", data_dir,
                                  "': ", ec.message());
  }
  auto impl = std::make_unique<Impl>();
  impl->dataset_dir = dataset_dir;
  impl->data_dir = data_dir;
  impl->info = std::move(info);
  impl->options = std::move(options);
  return std::unique_ptr<GraphWriter>(new GraphWriter(std::move(impl)));
}

arrow::Result<WriteStats> GraphWriter::WriteVertexType(
    const std::string& vertex_type, const std::shared_ptr<arrow::Table>& table) {
  return impl_->WriteVertexType(vertex_type, table);
}

arrow::Result<WriteStats> GraphWriter::WriteEdgeType(
    const std::string& edge_type, const std::shared_ptr<arrow::Table>& edge_table) {
  return impl_->WriteEdgeType(edge_type, edge_table, -1);
}

arrow::Result<WriteStats> GraphWriter::WriteEdgeType(
    const std::string& edge_type, const std::shared_ptr<arrow::Table>& edge_table,
    int64_t src_vertex_count) {
  return impl_->WriteEdgeType(edge_type, edge_table, src_vertex_count);
}

arrow::Status GraphWriter::Close() { return impl_->Close(); }
const GraphInfo& GraphWriter::info() const { return impl_->info; }
bool GraphWriter::closed() const { return impl_->closed; }

}  // namespace linkgar
