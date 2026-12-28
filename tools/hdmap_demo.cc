#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <iostream>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include <arrow/api.h>

#include "linkgar/arrow_util.h"
#include "linkgar/metadata.h"
#include "linkgar/reader.h"
#include "linkgar/writer.h"

namespace linkgar {
namespace {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

double NowUs() {
  return std::chrono::duration<double, std::micro>(Clock::now().time_since_epoch()).count();
}

std::string Mb(int64_t bytes) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.2f MB", static_cast<double>(bytes) / (1024.0 * 1024.0));
  return buf;
}

std::string Kb(int64_t bytes) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.1f KB", static_cast<double>(bytes) / 1024.0);
  return buf;
}

double Percentile(std::vector<double> values, double p) {
  if (values.empty()) return 0.0;
  std::sort(values.begin(), values.end());
  const size_t idx = static_cast<size_t>(p * static_cast<double>(values.size() - 1));
  return values[idx];
}

Property Prop(std::string name, std::string type) {
  Property p;
  p.name = std::move(name);
  p.data_type = std::move(type);
  return p;
}

PropertyGroup Group(std::string prefix, std::vector<Property> props) {
  PropertyGroup g;
  g.prefix = std::move(prefix);
  g.file_type = "parquet";
  g.properties = std::move(props);
  return g;
}

// Metadata for a lightweight HD map: lanes are vertices, lane links are edges
// carrying all link-bound attributes (action, foreground/background lanes, ...).
GraphInfo MakeHdmapInfo() {
  GraphInfo info;
  info.name = "hdmap_demo";
  info.prefix = "./";
  info.version = "gar/v1";
  info.x_linkgar.version = "linkgar/v1";
  info.x_linkgar.arrow_cache_root = "arrow/";

  VertexInfo lane;
  lane.type = "lane";
  lane.chunk_size = 4096;
  lane.prefix = "vertex/lane/";
  lane.property_groups.push_back(Group(
      "identity/", {Prop("lane_id", "int64"), Prop("lane_type", "int32"),
                    Prop("speed_limit", "float")}));
  lane.property_groups.push_back(
      Group("geometry/", {Prop("points_xy", "list<float>"), Prop("length", "double")}));
  info.vertices.push_back(std::move(lane));

  EdgeInfo link;
  link.src_type = "lane";
  link.edge_type = "lane_link_lane";
  link.dst_type = "lane";
  link.chunk_size = 16384;
  link.src_chunk_size = 4096;
  link.dst_chunk_size = 4096;
  link.directed = true;
  link.prefix = "edge/lane_link_lane/";
  AdjacentList adj;
  adj.ordered = true;
  adj.aligned_by = "src";
  adj.file_type = "parquet";
  link.adj_lists.push_back(std::move(adj));
  link.property_groups.push_back(Group(
      "identity/", {Prop("link_id", "int64"), Prop("action", "int32"),
                    Prop("action_label", "string"), Prop("confidence", "float")}));
  link.property_groups.push_back(Group(
      "lane_context/", {Prop("fg_lane_ids", "list<int64>"),
                        Prop("bg_lane_ids", "list<int64>"), Prop("is_virtual", "bool")}));
  link.property_groups.push_back(
      Group("geometry/", {Prop("points_xy", "list<float>"), Prop("length", "double")}));
  link.x_linkgar.version = "linkgar/v1";
  link.x_linkgar.edge_primary = true;
  link.x_linkgar.primary_key = "link_id";
  info.edges.push_back(std::move(link));
  return info;
}

constexpr int64_t kNumLanes = 40000;
constexpr int64_t kLinksPerLane = 2;
constexpr int64_t kNumLinks = kNumLanes * kLinksPerLane;
constexpr int64_t kBaseLinkId = 100000;

const char* kActionLabels[] = {"straight",      "turn_left",        "turn_right",
                               "u_turn",        "lane_change_left", "lane_change_right"};

std::shared_ptr<arrow::Table> MakeLaneTable() {
  std::vector<int64_t> lane_id;
  std::vector<int32_t> lane_type;
  std::vector<float> speed_limit;
  std::vector<std::vector<float>> points_xy;
  std::vector<double> length;
  lane_id.reserve(kNumLanes);
  lane_type.reserve(kNumLanes);
  speed_limit.reserve(kNumLanes);
  points_xy.reserve(kNumLanes);
  length.reserve(kNumLanes);
  for (int64_t i = 0; i < kNumLanes; ++i) {
    lane_id.push_back(1000 + i);
    lane_type.push_back(static_cast<int32_t>(i % 4));
    speed_limit.push_back(30.0f + static_cast<float>(i % 5) * 10.0f);
    std::vector<float> pts;
    pts.reserve(16);
    for (int k = 0; k < 8; ++k) {
      pts.push_back(static_cast<float>(i) * 0.5f + static_cast<float>(k) * 0.25f);
      pts.push_back(static_cast<float>(i % 13) * 0.6f + static_cast<float>(k) * 0.1f);
    }
    points_xy.push_back(std::move(pts));
    length.push_back(4.0 + static_cast<double>(i % 3) * 0.5);
  }
  return MakeTable(
      {"lane_id", "lane_type", "speed_limit", "points_xy", "length"},
      {Int64ArrayFromVector(lane_id), Int32ArrayFromVector(lane_type),
       FloatArrayFromVector(speed_limit), FloatListArrayFromVectors(points_xy),
       DoubleArrayFromVector(length)});
}

// Builds the link table in a shuffled row order (so the writer's CSR sort is
// meaningful and the dense index is a real permutation lookup table).
std::shared_ptr<arrow::Table> MakeLinkTable() {
  std::vector<int64_t> perm(static_cast<size_t>(kNumLinks));
  std::iota(perm.begin(), perm.end(), 0);
  std::shuffle(perm.begin(), perm.end(), std::mt19937(20240607));

  std::vector<int64_t> src, dst, link_id;
  std::vector<int32_t> action;
  std::vector<std::string> action_label;
  std::vector<float> confidence;
  std::vector<std::vector<int64_t>> fg, bg;
  std::vector<uint8_t> is_virtual;
  std::vector<std::vector<float>> points_xy;
  std::vector<double> length;
  src.reserve(kNumLinks);
  dst.reserve(kNumLinks);
  link_id.reserve(kNumLinks);
  action.reserve(kNumLinks);
  action_label.reserve(kNumLinks);
  confidence.reserve(kNumLinks);
  fg.reserve(kNumLinks);
  bg.reserve(kNumLinks);
  is_virtual.reserve(kNumLinks);
  points_xy.reserve(kNumLinks);
  length.reserve(kNumLinks);

  for (int64_t pos = 0; pos < kNumLinks; ++pos) {
    const int64_t e = perm[static_cast<size_t>(pos)];
    const int64_t lane = e / kLinksPerLane;
    const int64_t kind = e % kLinksPerLane;
    const int64_t target = (lane + (kind == 0 ? 1 : 3)) % kNumLanes;
    src.push_back(lane);
    dst.push_back(target);
    link_id.push_back(kBaseLinkId + e);
    const int32_t act = static_cast<int32_t>(e % 6);
    action.push_back(act);
    action_label.emplace_back(kActionLabels[act]);
    confidence.push_back(0.5f + static_cast<float>(e % 50) * 0.01f);
    fg.push_back({target, (target + 1) % kNumLanes});
    bg.push_back({(target + 7) % kNumLanes});
    is_virtual.push_back(static_cast<uint8_t>(e % 3 == 0 ? 1 : 0));
    std::vector<float> pts;
    pts.reserve(20);
    for (int k = 0; k < 10; ++k) {
      pts.push_back(static_cast<float>(lane) * 0.5f + static_cast<float>(k) * 0.4f);
      pts.push_back(static_cast<float>(target % 17) * 0.3f + static_cast<float>(k) * 0.05f);
    }
    points_xy.push_back(std::move(pts));
    length.push_back(5.0 + static_cast<double>(e % 7) * 0.25);
  }
  return MakeTable(
      {"src", "dst", "link_id", "action", "action_label", "confidence", "fg_lane_ids",
       "bg_lane_ids", "is_virtual", "points_xy", "length"},
      {Int64ArrayFromVector(src), Int64ArrayFromVector(dst), Int64ArrayFromVector(link_id),
       Int32ArrayFromVector(action), StringArrayFromVector(action_label),
       FloatArrayFromVector(confidence), Int64ListArrayFromVectors(fg),
       Int64ListArrayFromVectors(bg), BoolArrayFromVector(is_virtual),
       FloatListArrayFromVectors(points_xy), DoubleArrayFromVector(length)});
}

struct LatencyStats {
  double avg_us = 0;
  double p50_us = 0;
  double p99_us = 0;
  double max_us = 0;
};

LatencyStats Summarize(const std::vector<double>& samples) {
  LatencyStats s;
  if (samples.empty()) return s;
  double sum = 0;
  for (double v : samples) sum += v;
  s.avg_us = sum / static_cast<double>(samples.size());
  s.p50_us = Percentile(samples, 0.50);
  s.p99_us = Percentile(samples, 0.99);
  s.max_us = Percentile(samples, 1.0);
  return s;
}

arrow::Status Run(const std::string& dataset_dir) {
  std::error_code ec;
  fs::remove_all(dataset_dir, ec);

  // -------------------------------------------------------------------------
  // Write
  // -------------------------------------------------------------------------
  GraphInfo info = MakeHdmapInfo();
  ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dataset_dir, info));

  const double t0 = NowUs();
  const auto lane_table = MakeLaneTable();
  const auto link_table = MakeLinkTable();
  const double t_build = NowUs() - t0;
  const double t1 = NowUs();
  ARROW_ASSIGN_OR_RAISE(auto vstats, writer->WriteVertexType("lane", lane_table));
  const double t2 = NowUs();
  ARROW_ASSIGN_OR_RAISE(auto estats,
                        writer->WriteEdgeType("lane_link_lane", link_table));
  const double t3 = NowUs();
  ARROW_RETURN_NOT_OK(writer->Close());
  const double t4 = NowUs();

  std::cout << "== Write ==\n";
  std::cout << "dataset: " << dataset_dir << "\n";
  std::cout << "build in-memory table: " << (t_build / 1000.0) << " ms\n";
  std::cout << "vertex [lane]: " << vstats.num_vertices_or_edges << " vertices, "
            << vstats.vertex_chunks << " chunks, parquet " << vstats.parquet_files
            << " files / " << Mb(vstats.parquet_bytes) << ", arrow " << vstats.arrow_files
            << " files / " << Mb(vstats.arrow_bytes) << "\n";
  std::cout << "edge [lane_link_lane]: " << estats.num_vertices_or_edges << " edges, "
            << estats.edge_chunks << " edge chunks, parquet " << estats.parquet_files
            << " files / " << Mb(estats.parquet_bytes) << ", arrow " << estats.arrow_files
            << " files / " << Mb(estats.arrow_bytes) << ", index_mode=" << estats.index_mode
            << "\n";
  std::cout << "vertex write: " << ((t2 - t1) / 1000.0) << " ms, edge+index write: "
            << ((t3 - t2) / 1000.0) << " ms, metadata persist: " << ((t4 - t3) / 1000.0)
            << " ms\n\n";

  // -------------------------------------------------------------------------
  // Metadata
  // -------------------------------------------------------------------------
  std::cout << "== Metadata ==\n";
  for (const char* rel : {"hdmap_demo.graph.yml", "lane.vertex.yml",
                          "lane_lane_link_lane_lane.edge.yml"}) {
    ARROW_ASSIGN_OR_RAISE(auto text, ReadTextFile(JoinPath(dataset_dir, rel)));
    std::cout << "--- " << rel << " ---\n" << text;
  }
  std::cout << "\n";

  // -------------------------------------------------------------------------
  // Open + counts
  // -------------------------------------------------------------------------
  ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dataset_dir));
  OpenOptions parquet_only;
  parquet_only.prefer_arrow_cache = false;
  ARROW_ASSIGN_OR_RAISE(auto pq_reader, GraphReader::Open(dataset_dir, parquet_only));

  ARROW_ASSIGN_OR_RAISE(auto nv, reader->VertexCount("lane"));
  ARROW_ASSIGN_OR_RAISE(auto te, reader->TotalEdges("lane_link_lane"));
  const EdgeIndexSpec& spec = reader->info().edges[0].x_linkgar.index;
  std::cout << "== Read ==\n";
  std::cout << "open: vertices=" << nv << ", edges=" << te
            << ", edge index mode=" << spec.mode << " (base_id=" << spec.base_id
            << ", count=" << spec.count << ")\n";
  if (spec.mode == "dense") {
    std::cout << "dense index per-edge cost: 4 bytes (int32 lookup table), total ~"
              << Kb(4 * te) << "\n";
  }
  std::cout << "\n";

  // Query ids.
  const int64_t max_queries = 5000;
  std::vector<int64_t> query_ids;
  query_ids.reserve(max_queries);
  std::mt19937 rng(20241234);
  for (int64_t i = 0; i < max_queries; ++i) {
    query_ids.push_back(kBaseLinkId +
                        static_cast<int64_t>(rng() % static_cast<uint64_t>(kNumLinks)));
  }

  // -------------------------------------------------------------------------
  // Index lookup (LocateByEdgeId)
  // -------------------------------------------------------------------------
  {
    ARROW_ASSIGN_OR_RAISE(auto warm, reader->LocateByEdgeId("lane_link_lane", query_ids[0]));
    (void)warm;
    volatile int64_t sink = 0;
    const int iterations = 200000;
    const double start = NowUs();
    for (int i = 0; i < iterations; ++i) {
      const int64_t id = query_ids[static_cast<size_t>(i) % query_ids.size()];
      ARROW_ASSIGN_OR_RAISE(auto loc, reader->LocateByEdgeId("lane_link_lane", id));
      sink += loc.csr_ordinal;
    }
    (void)sink;
    const double elapsed = NowUs() - start;
    std::cout << "== LocateByEdgeId ==\n";
    std::cout << iterations << " lookups: avg " << (elapsed * 1000.0 / iterations)
              << " ns/lookup (" << spec.mode << ")\n\n";
  }

  // -------------------------------------------------------------------------
  // Point queries: ReadLink (identity group only, columns action/action_label)
  // -------------------------------------------------------------------------
  auto run_point_queries = [&](GraphReader& r, int64_t count,
                               bool include_endpoints) -> arrow::Result<LatencyStats> {
    const std::vector<std::string> groups = {"identity"};
    const std::vector<std::string> columns = {"action", "action_label"};
    // Warm up lazy index loading / page cache.
    ARROW_ASSIGN_OR_RAISE(
        auto warm, r.ReadLink("lane_link_lane", query_ids[0], groups, columns,
                              include_endpoints));
    (void)warm;
    std::vector<double> samples;
    samples.reserve(static_cast<size_t>(count));
    volatile int64_t checksum = 0;
    for (int64_t i = 0; i < count; ++i) {
      const int64_t id = query_ids[static_cast<size_t>(i) % query_ids.size()];
      const double start = NowUs();
      ARROW_ASSIGN_OR_RAISE(
          auto table, r.ReadLink("lane_link_lane", id, groups, columns, include_endpoints));
      const double elapsed = NowUs() - start;
      samples.push_back(elapsed);
      checksum += table->num_rows() * table->num_columns();
    }
    (void)checksum;
    return Summarize(samples);
  };

  LatencyStats arrow_stats;
  LatencyStats parquet_stats;
  ARROW_ASSIGN_OR_RAISE(arrow_stats, run_point_queries(*reader, 5000, true));
  ARROW_ASSIGN_OR_RAISE(parquet_stats, run_point_queries(*pq_reader, 100, true));

  std::cout << "== Random point query (ReadLink, identity group, columns=action/action_label) ==\n";
  std::cout << "Arrow IPC mmap (5000 iters): avg " << arrow_stats.avg_us << " us, p50 "
            << arrow_stats.p50_us << " us, p99 " << arrow_stats.p99_us << " us, max "
            << arrow_stats.max_us << " us\n";
  std::cout << "Parquet decode   ( 100 iters): avg " << parquet_stats.avg_us << " us, p50 "
            << parquet_stats.p50_us << " us, p99 " << parquet_stats.p99_us << " us\n\n";

  // -------------------------------------------------------------------------
  // Memory footprint per lookup: Arrow mmap should hold almost nothing in the
  // Arrow memory pool, while Parquet holds the decoded chunk.
  // -------------------------------------------------------------------------
  auto measure_pool_bytes = [&](GraphReader& r) -> arrow::Result<int64_t> {
    auto pool = arrow::default_memory_pool();
    const int64_t before = pool->bytes_allocated();
    ARROW_ASSIGN_OR_RAISE(auto table,
                          r.ReadLink("lane_link_lane", query_ids[1], {"identity"},
                                     {"link_id", "action", "action_label"}, false));
    const int64_t held = pool->bytes_allocated() - before;
    (void)table;  // still alive while measuring
    return held;
  };
  ARROW_ASSIGN_OR_RAISE(int64_t arrow_held, measure_pool_bytes(*reader));
  ARROW_ASSIGN_OR_RAISE(int64_t parquet_held, measure_pool_bytes(*pq_reader));
  std::cout << "== Per-read footprint (Arrow pool bytes, one link's identity projection) ==\n";
  std::cout << "Arrow IPC mmap: " << Kb(arrow_held) << " (zero-copy slice, headers/metadata only)\n";
  std::cout << "Parquet decode: " << Kb(parquet_held) << " (must decode the entire chunk)\n\n";

  // -------------------------------------------------------------------------
  // CSR traversal: GetOutEdges for random source lanes.
  // -------------------------------------------------------------------------
  {
    const int traversals = 1000;
    std::vector<double> samples;
    samples.reserve(traversals);
    int64_t total_rows = 0;
    for (int i = 0; i < traversals; ++i) {
      const int64_t lane =
          static_cast<int64_t>(rng() % static_cast<uint64_t>(kNumLanes));
      const double start = NowUs();
      ARROW_ASSIGN_OR_RAISE(
          auto table, reader->GetOutEdges("lane_link_lane", lane, {"identity"},
                                          {"action", "action_label"}, true));
      const double elapsed = NowUs() - start;
      samples.push_back(elapsed);
      total_rows += table->num_rows();
    }
    const LatencyStats s = Summarize(samples);
    std::cout << "== CSR traversal (GetOutEdges, " << traversals << " source lanes, "
              << total_rows << " edges returned) ==\n";
    std::cout << "avg " << s.avg_us << " us, p50 " << s.p50_us << " us, p99 " << s.p99_us
              << " us\n\n";
  }

  // -------------------------------------------------------------------------
  // Example single link read (pretty print one row).
  // -------------------------------------------------------------------------
  {
    ARROW_ASSIGN_OR_RAISE(auto table,
                          reader->ReadLink("lane_link_lane", kBaseLinkId + 12));
    std::cout << "== Example: ReadLink(link_id=" << (kBaseLinkId + 12) << ") ==\n";
    std::cout << "schema: ";
    for (int i = 0; i < table->num_columns(); ++i) {
      if (i > 0) std::cout << ", ";
      std::cout << table->schema()->field(i)->name();
    }
    std::cout << "\nrows: " << table->num_rows() << "\n\n";
  }

  std::cout << "Demo dataset written to: " << dataset_dir << "\n";
  return arrow::Status::OK();
}

}  // namespace
}  // namespace linkgar

int main(int argc, char** argv) {
  const std::string dataset_dir = argc > 1 ? argv[1] : "demo_data";
  const arrow::Status status = linkgar::Run(dataset_dir);
  if (!status.ok()) {
    std::cerr << "Demo failed: " << status.ToString() << "\n";
    return 1;
  }
  return 0;
}
