#include <cstdint>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include <arrow/api.h>
#include <arrow/array/builder_primitive.h>

#include "linkgar/arrow_util.h"
#include "linkgar/metadata.h"
#include "linkgar/reader.h"
#include "linkgar/types.h"
#include "linkgar/writer.h"
#include "linkgar/yaml.h"

namespace linkgar {
namespace {

namespace fs = std::filesystem;

std::string g_data_dir;

#define LG_CHECK(cond)                                                          \
  do {                                                                          \
    if (!(cond)) {                                                              \
      return arrow::Status::Invalid(std::string("CHECK failed at ") + __FILE__ + \
                                    ":" + std::to_string(__LINE__) + ": " #cond); \
    }                                                                           \
  } while (0)

// ---------------------------------------------------------------------------
// Arrow table helpers
// ---------------------------------------------------------------------------
std::shared_ptr<arrow::Array> FlatColumn(const std::shared_ptr<arrow::Table>& table,
                                         const std::string& name) {
  if (table == nullptr) return nullptr;
  auto chunked = table->GetColumnByName(name);
  if (chunked == nullptr || chunked->num_chunks() == 0) return nullptr;
  if (chunked->num_chunks() == 1) return chunked->chunk(0);
  auto combined = table->CombineChunks();
  if (!combined.ok()) return nullptr;
  auto combined_column = (*combined)->GetColumnByName(name);
  if (combined_column == nullptr || combined_column->num_chunks() == 0) return nullptr;
  return combined_column->chunk(0);
}

int64_t Int64At(const std::shared_ptr<arrow::Table>& t, const std::string& col, int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::INT64) return -999999;
  return static_cast<const arrow::Int64Array&>(*a).Value(row);
}

int32_t Int32At(const std::shared_ptr<arrow::Table>& t, const std::string& col, int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::INT32) return -999999;
  return static_cast<const arrow::Int32Array&>(*a).Value(row);
}

double DoubleAt(const std::shared_ptr<arrow::Table>& t, const std::string& col, int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::DOUBLE) return -999999.0;
  return static_cast<const arrow::DoubleArray&>(*a).Value(row);
}

float FloatAt(const std::shared_ptr<arrow::Table>& t, const std::string& col, int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::FLOAT) return -999999.0f;
  return static_cast<const arrow::FloatArray&>(*a).Value(row);
}

bool BoolAt(const std::shared_ptr<arrow::Table>& t, const std::string& col, int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::BOOL) return false;
  return static_cast<const arrow::BooleanArray&>(*a).Value(row);
}

std::string StringAt(const std::shared_ptr<arrow::Table>& t, const std::string& col,
                     int64_t row) {
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::STRING) return "<bad-string>";
  return static_cast<const arrow::StringArray&>(*a).GetString(row);
}

std::vector<int64_t> ListInt64At(const std::shared_ptr<arrow::Table>& t,
                                 const std::string& col, int64_t row) {
  std::vector<int64_t> out;
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::LIST) return out;
  const auto& list = static_cast<const arrow::ListArray&>(*a);
  const auto values = std::static_pointer_cast<arrow::Int64Array>(list.values());
  const int64_t begin = list.value_offset(row);
  const int64_t end = list.value_offset(row + 1);
  for (int64_t i = begin; i < end; ++i) out.push_back(values->Value(i));
  return out;
}

std::vector<float> ListFloatAt(const std::shared_ptr<arrow::Table>& t, const std::string& col,
                               int64_t row) {
  std::vector<float> out;
  auto a = FlatColumn(t, col);
  if (a == nullptr || a->type()->id() != arrow::Type::LIST) return out;
  const auto& list = static_cast<const arrow::ListArray&>(*a);
  const auto values = std::static_pointer_cast<arrow::FloatArray>(list.values());
  const int64_t begin = list.value_offset(row);
  const int64_t end = list.value_offset(row + 1);
  for (int64_t i = begin; i < end; ++i) out.push_back(values->Value(i));
  return out;
}

std::vector<std::string> SchemaNames(const std::shared_ptr<arrow::Table>& table) {
  std::vector<std::string> names;
  if (table == nullptr) return names;
  for (int i = 0; i < table->num_columns(); ++i) {
    names.push_back(table->schema()->field(i)->name());
  }
  return names;
}

std::string FreshDir(const std::string& name) {
  fs::path p = fs::path(g_data_dir) / name;
  std::error_code ec;
  fs::remove_all(p, ec);
  return p.string();
}

// ---------------------------------------------------------------------------
// Metadata helpers
// ---------------------------------------------------------------------------
Property Prop(std::string name, std::string type) {
  Property p;
  p.name = std::move(name);
  p.data_type = std::move(type);
  p.is_primary = false;
  p.is_nullable = true;
  return p;
}

PropertyGroup Group(std::string prefix, std::vector<Property> props) {
  PropertyGroup g;
  g.prefix = std::move(prefix);
  g.file_type = "parquet";
  g.properties = std::move(props);
  return g;
}

GraphInfo MakeHdmapInfo(int64_t vertex_chunk_size, int64_t edge_chunk_size,
                        int64_t src_chunk_size) {
  GraphInfo info;
  info.name = "hdmap";
  info.prefix = "./";
  info.version = "gar/v1";
  info.x_linkgar.version = "linkgar/v1";
  info.x_linkgar.arrow_cache_root = "arrow/";

  VertexInfo lane;
  lane.type = "lane";
  lane.chunk_size = vertex_chunk_size;
  lane.prefix = "vertex/lane/";
  lane.property_groups.push_back(Group(
      "identity/", {Prop("lane_id", "int64"), Prop("speed_limit", "float"),
                    Prop("name", "string")}));
  lane.property_groups.push_back(
      Group("geometry/", {Prop("points_xy", "list<float>"), Prop("length", "double")}));
  info.vertices.push_back(std::move(lane));

  EdgeInfo edge;
  edge.src_type = "lane";
  edge.edge_type = "lane_link_lane";
  edge.dst_type = "lane";
  edge.chunk_size = edge_chunk_size;
  edge.src_chunk_size = src_chunk_size;
  edge.dst_chunk_size = src_chunk_size;
  edge.directed = true;
  edge.prefix = "edge/lane_link_lane/";
  AdjacentList adj;
  adj.ordered = true;
  adj.aligned_by = "src";
  adj.file_type = "parquet";
  edge.adj_lists.push_back(std::move(adj));
  edge.property_groups.push_back(Group(
      "identity/", {Prop("link_id", "int64"), Prop("action", "int32"),
                    Prop("action_label", "string")}));
  edge.property_groups.push_back(Group(
      "lane_context/", {Prop("fg_lane_ids", "list<int64>"), Prop("bg_lane_ids", "list<int64>"),
                        Prop("is_virtual", "bool")}));
  edge.property_groups.push_back(
      Group("geometry/", {Prop("points_xy", "list<float>"), Prop("length", "double")}));
  edge.x_linkgar.version = "linkgar/v1";
  edge.x_linkgar.edge_primary = true;
  edge.x_linkgar.primary_key = "link_id";
  info.edges.push_back(std::move(edge));
  return info;
}

// ---------------------------------------------------------------------------
// Data helpers
// ---------------------------------------------------------------------------
struct EdgeRow {
  int64_t src = 0;
  int64_t dst = 0;
  int64_t link_id = 0;
  int32_t action = 0;
  std::string label = "straight";
  std::vector<int64_t> fg;
  std::vector<int64_t> bg;
  bool virt = false;
  std::vector<float> pts = {0.0f, 0.0f};
  double len = 1.0;
};

EdgeRow MakeRow(int64_t src, int64_t dst, int64_t link_id, int32_t action = 0,
                std::string label = "straight", std::vector<int64_t> fg = {},
                std::vector<int64_t> bg = {}, bool virt = false,
                std::vector<float> pts = {0.0f, 0.0f}, double len = 1.0) {
  EdgeRow r;
  r.src = src;
  r.dst = dst;
  r.link_id = link_id;
  r.action = action;
  r.label = std::move(label);
  r.fg = std::move(fg);
  r.bg = std::move(bg);
  r.virt = virt;
  r.pts = std::move(pts);
  r.len = len;
  return r;
}

const EdgeRow* FindRow(const std::vector<EdgeRow>& rows, int64_t link_id) {
  for (const auto& r : rows) {
    if (r.link_id == link_id) return &r;
  }
  return nullptr;
}

std::shared_ptr<arrow::Table> MakeLaneTable(int64_t n) {
  std::vector<int64_t> lane_id;
  std::vector<float> speed;
  std::vector<std::string> name;
  std::vector<std::vector<float>> pts;
  std::vector<double> len;
  for (int64_t i = 0; i < n; ++i) {
    lane_id.push_back(100 + i);
    speed.push_back(30.0f + static_cast<float>(i));
    name.push_back("lane_" + std::to_string(i));
    pts.push_back({static_cast<float>(i), static_cast<float>(i) + 0.5f,
                   static_cast<float>(i) + 1.0f, static_cast<float>(i) + 1.5f});
    len.push_back(10.0 + static_cast<double>(i));
  }
  return MakeTable(
      {"lane_id", "speed_limit", "name", "points_xy", "length"},
      {Int64ArrayFromVector(lane_id), FloatArrayFromVector(speed),
       StringArrayFromVector(name), FloatListArrayFromVectors(pts),
       DoubleArrayFromVector(len)});
}

std::shared_ptr<arrow::Table> MakeEdgeTable(const std::vector<EdgeRow>& rows) {
  std::vector<int64_t> src, dst, link_id;
  std::vector<int32_t> action;
  std::vector<std::string> label;
  std::vector<std::vector<int64_t>> fg, bg;
  std::vector<uint8_t> virt;
  std::vector<std::vector<float>> pts;
  std::vector<double> len;
  for (const auto& r : rows) {
    src.push_back(r.src);
    dst.push_back(r.dst);
    link_id.push_back(r.link_id);
    action.push_back(r.action);
    label.push_back(r.label);
    fg.push_back(r.fg);
    bg.push_back(r.bg);
    virt.push_back(r.virt ? 1 : 0);
    pts.push_back(r.pts);
    len.push_back(r.len);
  }
  return MakeTable(
      {"src", "dst", "link_id", "action", "action_label", "fg_lane_ids", "bg_lane_ids",
       "is_virtual", "points_xy", "length"},
      {Int64ArrayFromVector(src), Int64ArrayFromVector(dst), Int64ArrayFromVector(link_id),
       Int32ArrayFromVector(action), StringArrayFromVector(label),
       Int64ListArrayFromVectors(fg), Int64ListArrayFromVectors(bg),
       BoolArrayFromVector(virt), FloatListArrayFromVectors(pts),
       DoubleArrayFromVector(len)});
}

arrow::Status CheckFullRow(const std::shared_ptr<arrow::Table>& table, int64_t row,
                           const EdgeRow& expected) {
  LG_CHECK(Int64At(table, "src", row) == expected.src);
  LG_CHECK(Int64At(table, "dst", row) == expected.dst);
  LG_CHECK(Int64At(table, "link_id", row) == expected.link_id);
  LG_CHECK(Int32At(table, "action", row) == expected.action);
  LG_CHECK(StringAt(table, "action_label", row) == expected.label);
  LG_CHECK(ListInt64At(table, "fg_lane_ids", row) == expected.fg);
  LG_CHECK(ListInt64At(table, "bg_lane_ids", row) == expected.bg);
  LG_CHECK(BoolAt(table, "is_virtual", row) == expected.virt);
  LG_CHECK(ListFloatAt(table, "points_xy", row) == expected.pts);
  LG_CHECK(DoubleAt(table, "length", row) == expected.len);
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: YAML parser / dumper
// ---------------------------------------------------------------------------
arrow::Status TestYaml() {
  const std::string text =
      "# comment\n"
      "name: \"hd map\"\n"
      "prefix: './'\n"
      "chunk_size: 1024 # inline comment\n"
      "enabled: true\n"
      "empty_list: []\n"
      "empty_map: {}\n"
      "vertices:\n"
      "  - a.vertex.yml\n"
      "  - b.vertex.yml\n"
      "nested:\n"
      "  - name: x\n"
      "    props:\n"
      "      - foo: 1\n"
      "        bar: \"baz\"\n"
      "      - foo: 2\n"
      "        bar: 'qux'\n"
      "  - name: y\n"
      "    props: []\n"
      "quoted_num: \"123\"\n";
  ARROW_ASSIGN_OR_RAISE(YamlNode root, ParseYaml(text));
  LG_CHECK(root.IsMap());
  LG_CHECK(root["name"].AsString() == "hd map");
  LG_CHECK(root["prefix"].AsString() == "./");
  LG_CHECK(root["chunk_size"].AsInt64() == 1024);
  LG_CHECK(root["enabled"].AsBool());
  LG_CHECK(root["empty_list"].IsSeq() && root["empty_list"].seq_items().empty());
  LG_CHECK(root["empty_map"].IsMap() && root["empty_map"].map_items().empty());
  LG_CHECK(root["vertices"].seq_items().size() == 2);
  LG_CHECK(root["vertices"].seq_items()[1].AsString() == "b.vertex.yml");
  const auto& nested = root["nested"].seq_items();
  LG_CHECK(nested.size() == 2);
  LG_CHECK(nested[0]["name"].AsString() == "x");
  LG_CHECK(nested[0]["props"].seq_items().size() == 2);
  LG_CHECK(nested[0]["props"].seq_items()[1]["bar"].AsString() == "qux");
  LG_CHECK(nested[1]["props"].IsSeq() && nested[1]["props"].seq_items().empty());
  LG_CHECK(root["quoted_num"].AsString() == "123");

  const std::string dumped = DumpYaml(root);
  ARROW_ASSIGN_OR_RAISE(YamlNode again, ParseYaml(dumped));
  LG_CHECK(again["name"].AsString() == "hd map");
  LG_CHECK(again["chunk_size"].AsInt64() == 1024);
  LG_CHECK(again["empty_list"].IsSeq());
  LG_CHECK(again["empty_map"].IsMap());
  const auto& nested2 = again["nested"].seq_items();
  LG_CHECK(nested2.size() == 2);
  LG_CHECK(nested2[0]["props"].seq_items().size() == 2);
  LG_CHECK(nested2[0]["props"].seq_items()[0]["foo"].AsInt64() == 1);
  LG_CHECK(nested2[0]["props"].seq_items()[1]["bar"].AsString() == "qux");
  LG_CHECK(nested2[1]["props"].seq_items().empty());

  YamlNode seq = YamlNode::Seq();
  seq.Push(YamlNode::Scalar("a"));
  seq.Push(YamlNode::Scalar("b"));
  ARROW_ASSIGN_OR_RAISE(YamlNode seq_again, ParseYaml(DumpYaml(seq)));
  LG_CHECK(seq_again.IsSeq() && seq_again.seq_items().size() == 2);
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: metadata parse / dump / validation
// ---------------------------------------------------------------------------
arrow::Status TestMetadata() {
  GraphInfo info = MakeHdmapInfo(4, 3, 4);
  info.edges[0].x_linkgar.index.mode = "dense";
  info.edges[0].x_linkgar.index.base_id = 100;
  info.edges[0].x_linkgar.index.count = 13;
  info.edges[0].x_linkgar.index.file_type = "arrow";
  info.edges[0].x_linkgar.index.path = "edge/lane_link_lane/index/lane_link_lane_index.arrow";

  // Vertex metadata roundtrip.
  const std::string vertex_yml = DumpVertexInfoYaml(info.vertices[0]);
  ARROW_ASSIGN_OR_RAISE(VertexInfo v2, ParseVertexInfoYaml(vertex_yml));
  LG_CHECK(v2.type == "lane");
  LG_CHECK(v2.chunk_size == 4);
  LG_CHECK(v2.prefix == "vertex/lane/");
  LG_CHECK(v2.property_groups.size() == 2);
  LG_CHECK(v2.property_groups[0].properties.size() == 3);
  LG_CHECK(v2.property_groups[0].properties[0].name == "lane_id");
  LG_CHECK(v2.property_groups[0].properties[0].data_type == "int64");
  LG_CHECK(v2.property_groups[1].properties[0].data_type == "list<float>");
  LG_CHECK(v2.PropertyGroupChunkPath(v2.property_groups[0], 2) ==
           "vertex/lane/identity/chunk2");
  LG_CHECK(v2.VertexCountPath() == "vertex/lane/vertex_count");

  // Edge metadata roundtrip.
  const std::string edge_yml = DumpEdgeInfoYaml(info.edges[0]);
  ARROW_ASSIGN_OR_RAISE(EdgeInfo e2, ParseEdgeInfoYaml(edge_yml));
  LG_CHECK(e2.src_type == "lane" && e2.edge_type == "lane_link_lane" &&
           e2.dst_type == "lane");
  LG_CHECK(e2.chunk_size == 3 && e2.src_chunk_size == 4 && e2.dst_chunk_size == 4);
  LG_CHECK(e2.OrderedBySourceAdj() != nullptr);
  LG_CHECK(e2.property_groups.size() == 3);
  LG_CHECK(e2.x_linkgar.edge_primary);
  LG_CHECK(e2.x_linkgar.primary_key == "link_id");
  LG_CHECK(e2.x_linkgar.index.mode == "dense");
  LG_CHECK(e2.x_linkgar.index.base_id == 100);
  LG_CHECK(e2.x_linkgar.index.count == 13);
  LG_CHECK(e2.x_linkgar.index.file_type == "arrow");
  LG_CHECK(e2.x_linkgar.index.path ==
           "edge/lane_link_lane/index/lane_link_lane_index.arrow");
  LG_CHECK(e2.AdjListChunkPath(1, 2) ==
           "edge/lane_link_lane/ordered_by_source/adj_list/part1/chunk2");
  LG_CHECK(e2.OffsetChunkPath(2) == "edge/lane_link_lane/ordered_by_source/offset/chunk2");
  LG_CHECK(e2.EdgeCountPath(1) == "edge/lane_link_lane/ordered_by_source/edge_count1");
  LG_CHECK(e2.VertexCountPath() == "edge/lane_link_lane/ordered_by_source/vertex_count");
  LG_CHECK(e2.PropertyGroupChunkPath(e2.property_groups[0], 1, 2) ==
           "edge/lane_link_lane/ordered_by_source/identity/part1/chunk2");

  // Graph metadata roundtrip.
  const std::string graph_yml = DumpGraphInfoYaml(info);
  ARROW_ASSIGN_OR_RAISE(GraphInfo g2, ParseGraphInfoYaml(graph_yml));
  LG_CHECK(g2.name == "hdmap");
  LG_CHECK(g2.prefix == "./");
  LG_CHECK(g2.x_linkgar.version == "linkgar/v1");
  LG_CHECK(g2.x_linkgar.arrow_cache_root == "arrow/");
  LG_CHECK(g2.vertex_files.empty());
  LG_CHECK(g2.edge_files.empty());

  // Parse a hand-written GraphAr-style edge yml (empty index allowed before write).
  const std::string external_edge_yml =
      "src_type: lane\n"
      "edge_type: lane_link_lane\n"
      "dst_type: lane\n"
      "chunk_size: 1024\n"
      "src_chunk_size: 1024\n"
      "dst_chunk_size: 1024\n"
      "directed: true\n"
      "prefix: edge/lane_link_lane/\n"
      "adj_lists:\n"
      "  - ordered: true\n"
      "    aligned_by: src\n"
      "    file_type: parquet\n"
      "property_groups:\n"
      "  - prefix: identity/\n"
      "    file_type: parquet\n"
      "    properties:\n"
      "      - name: link_id\n"
      "        data_type: int64\n"
      "        is_primary: true\n"
      "        is_nullable: false\n"
      "version: gar/v1\n"
      "x_linkgar:\n"
      "  edge_primary: true\n"
      "  primary_key: link_id\n";
  ARROW_ASSIGN_OR_RAISE(EdgeInfo e3, ParseEdgeInfoYaml(external_edge_yml));
  LG_CHECK(e3.OrderedBySourceAdj() != nullptr);
  LG_CHECK(e3.property_groups[0].properties[0].is_primary);
  LG_CHECK(!e3.property_groups[0].properties[0].is_nullable);
  LG_CHECK(e3.x_linkgar.edge_primary && e3.x_linkgar.primary_key == "link_id");
  LG_CHECK(e3.x_linkgar.index.mode.empty());

  // Validation failures.
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.vertices[0].property_groups.clear();
    LG_CHECK(!ValidateVertexInfo(bad.vertices[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.vertices[0].property_groups[0].properties[0].data_type = "uint128";
    LG_CHECK(!ValidateVertexInfo(bad.vertices[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.vertices[0].property_groups[1].properties.push_back(Prop("lane_id", "int64"));
    LG_CHECK(!ValidateVertexInfo(bad.vertices[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].adj_lists[0].ordered = false;
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].property_groups[0].properties.push_back(Prop("src", "int64"));
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].x_linkgar.primary_key = "missing";
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].property_groups[0].properties[0].data_type = "int32";
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].x_linkgar.index.mode = "dense";
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(4, 3, 4);
    bad.edges[0].x_linkgar.index.mode = "bogus";
    bad.edges[0].x_linkgar.index.path = "x.arrow";
    LG_CHECK(!ValidateEdgeInfo(bad.edges[0]).ok());
  }
  {
    LG_CHECK(!ParseVertexInfoYaml("type: lane\nchunk_size: 1\n").ok());
  }
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: full write / read on the "basic" dataset
// ---------------------------------------------------------------------------
std::vector<EdgeRow> BasicRows() {
  return {
      MakeRow(7, 8, 500, 1, "go", {1, 2}, {3}, true, {0, 0, 1, 1}, 1.5),
      MakeRow(2, 3, 10, 2, "turn_left", {4}, {5, 6}, false, {1, 1, 2, 2}, 2.5),
      MakeRow(7, 9, 42, 3, "turn_right", {}, {7}, true, {2, 2, 3, 3}, 3.5),
      MakeRow(0, 1, 7, 0, "straight", {8, 9}, {}, false, {3, 3, 4, 4}, 4.5),
      MakeRow(2, 2, 900, 1, "u_turn", {1}, {2, 3}, true, {4, 4, 5, 5}, 5.5),
      MakeRow(5, 6, 123, 2, "go", {6}, {7}, false, {5, 5, 6, 6}, 6.5),
      MakeRow(0, 2, 3, 0, "straight", {2, 3}, {4}, true, {6, 6, 7, 7}, 7.5),
      MakeRow(9, 0, 777, 1, "go", {0}, {1, 2}, false, {7, 7, 8, 8}, 8.5),
      MakeRow(2, 4, 55, 2, "turn_left", {3}, {4, 5}, true, {8, 8, 9, 9}, 9.5),
      MakeRow(4, 5, 888, 3, "turn_right", {5}, {6}, false, {9, 9, 10, 10}, 10.5),
      MakeRow(6, 7, 999, 0, "straight", {7, 8}, {9}, true, {10, 10, 11, 11}, 11.5),
      MakeRow(7, 0, 12, 1, "go", {1}, {2}, false, {11, 11, 12, 12}, 12.5),
      MakeRow(7, 5, 333, 2, "turn_left", {4}, {5}, true, {12, 12, 13, 13}, 13.5),
  };
}

arrow::Status CheckOutVertex(GraphReader& reader, const std::vector<EdgeRow>& rows,
                             int64_t vertex) {
  ARROW_ASSIGN_OR_RAISE(auto table, reader.GetOutEdges("lane_link_lane", vertex));
  std::vector<const EdgeRow*> expected;
  for (const auto& r : rows) {
    if (r.src == vertex) expected.push_back(&r);
  }
  LG_CHECK(table->num_rows() == static_cast<int64_t>(expected.size()));
  const std::vector<std::string> cols = {"src", "dst", "link_id", "action", "action_label",
                                         "fg_lane_ids", "bg_lane_ids", "is_virtual",
                                         "points_xy", "length"};
  LG_CHECK(SchemaNames(table) == cols);
  for (size_t i = 0; i < expected.size(); ++i) {
    ARROW_RETURN_NOT_OK(CheckFullRow(table, static_cast<int64_t>(i), *expected[i]));
  }
  return arrow::Status::OK();
}

arrow::Status TestWriteReadBasic() {
  const std::string dir = FreshDir("basic");
  const std::vector<EdgeRow> rows = BasicRows();

  ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(4, 3, 4)));

  ARROW_ASSIGN_OR_RAISE(auto vstats, writer->WriteVertexType("lane", MakeLaneTable(10)));
  LG_CHECK(vstats.num_vertices_or_edges == 10);
  LG_CHECK(vstats.vertex_chunks == 3);
  LG_CHECK(vstats.parquet_files == 6);
  LG_CHECK(vstats.arrow_files == 6);
  LG_CHECK(vstats.parquet_bytes > 0 && vstats.arrow_bytes > 0);

  ARROW_ASSIGN_OR_RAISE(auto estats,
                        writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)));
  LG_CHECK(estats.num_vertices_or_edges == 13);
  LG_CHECK(estats.edge_chunks == 6);
  LG_CHECK(estats.parquet_files == 27);
  LG_CHECK(estats.arrow_files == 28);
  LG_CHECK(estats.index_mode == "sorted");

  ARROW_RETURN_NOT_OK(writer->Close());
  LG_CHECK(writer->closed());
  ARROW_RETURN_NOT_OK(writer->Close());
  LG_CHECK(!writer->WriteVertexType("lane", MakeLaneTable(10)).ok());

  // Physical files exist.
  auto has = [&](const std::string& rel) { return fs::exists(fs::path(dir) / rel); };
  LG_CHECK(has("hdmap.graph.yml"));
  LG_CHECK(has("lane.vertex.yml"));
  LG_CHECK(has("lane_lane_link_lane_lane.edge.yml"));
  LG_CHECK(has("vertex/lane/identity/chunk0"));
  LG_CHECK(has("vertex/lane/geometry/chunk2"));
  LG_CHECK(has("vertex/lane/vertex_count"));
  LG_CHECK(has("edge/lane_link_lane/ordered_by_source/offset/chunk1"));
  LG_CHECK(has("edge/lane_link_lane/ordered_by_source/adj_list/part0/chunk0"));
  LG_CHECK(has("edge/lane_link_lane/ordered_by_source/identity/part1/chunk1"));
  LG_CHECK(has("edge/lane_link_lane/ordered_by_source/edge_count2"));
  LG_CHECK(has("edge/lane_link_lane/ordered_by_source/vertex_count"));
  LG_CHECK(has("edge/lane_link_lane/index/lane_link_lane_index.arrow"));
  LG_CHECK(has("arrow/vertex/lane/identity/chunk0.arrow"));
  LG_CHECK(has("arrow/edge/lane_link_lane/ordered_by_source/geometry/part0/chunk1.arrow"));

  // Metadata reload.
  ARROW_ASSIGN_OR_RAISE(GraphInfo loaded, LoadGraphInfo(dir));
  LG_CHECK(loaded.name == "hdmap");
  LG_CHECK(loaded.vertices.size() == 1 && loaded.edges.size() == 1);
  LG_CHECK(loaded.edges[0].x_linkgar.index.mode == "sorted");
  LG_CHECK(loaded.edges[0].x_linkgar.index.count == 13);
  LG_CHECK(loaded.edges[0].x_linkgar.index.path ==
           "edge/lane_link_lane/index/lane_link_lane_index.arrow");

  ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
  LG_CHECK(reader->info().name == "hdmap");
  ARROW_ASSIGN_OR_RAISE(auto reader2, GraphReader::Open(dir + "/hdmap.graph.yml"));
  LG_CHECK(reader2->info().name == "hdmap");

  ARROW_ASSIGN_OR_RAISE(auto nv, reader->VertexCount("lane"));
  LG_CHECK(nv == 10);
  ARROW_ASSIGN_OR_RAISE(auto te, reader->TotalEdges("lane_link_lane"));
  LG_CHECK(te == 13);
  ARROW_ASSIGN_OR_RAISE(auto counts, reader->EdgeCountsPerVertexChunk("lane_link_lane"));
  LG_CHECK((counts == std::vector<int64_t>{5, 7, 1}));

  // Vertex property group reads.
  ARROW_ASSIGN_OR_RAISE(auto vg0, reader->ReadVertexPropertyGroup("lane", "identity", 0));
  LG_CHECK(vg0->num_rows() == 4);
  LG_CHECK((SchemaNames(vg0) ==
            std::vector<std::string>{"_graphArVertexIndex", "lane_id", "speed_limit", "name"}));
  LG_CHECK(Int64At(vg0, "_graphArVertexIndex", 3) == 3);
  LG_CHECK(Int64At(vg0, "lane_id", 3) == 103);
  LG_CHECK(FloatAt(vg0, "speed_limit", 2) == 32.0f);
  LG_CHECK(StringAt(vg0, "name", 1) == "lane_1");
  ARROW_ASSIGN_OR_RAISE(auto vg2, reader->ReadVertexPropertyGroup("lane", "identity", 2));
  LG_CHECK(vg2->num_rows() == 2);
  LG_CHECK(Int64At(vg2, "_graphArVertexIndex", 1) == 9);
  LG_CHECK(Int64At(vg2, "lane_id", 1) == 109);
  ARROW_ASSIGN_OR_RAISE(auto geo1,
                        reader->ReadVertexPropertyGroup("lane", "geometry", 1, {"length"}));
  LG_CHECK(geo1->num_rows() == 4);
  LG_CHECK(SchemaNames(geo1) == std::vector<std::string>{"length"});
  LG_CHECK(DoubleAt(geo1, "length", 0) == 14.0);

  // Adjacency / offsets / edge property group raw reads.
  ARROW_ASSIGN_OR_RAISE(auto adj, reader->ReadAdjListChunk("lane_link_lane", 0, 0));
  LG_CHECK(adj->num_rows() == 3);
  LG_CHECK((SchemaNames(adj) ==
            std::vector<std::string>{"_graphArSrcIndex", "_graphArDstIndex"}));
  LG_CHECK(Int64At(adj, "_graphArSrcIndex", 0) == 0);
  LG_CHECK(Int64At(adj, "_graphArSrcIndex", 2) == 2);
  LG_CHECK(Int64At(adj, "_graphArDstIndex", 0) == 1);
  LG_CHECK(Int64At(adj, "_graphArDstIndex", 1) == 2);
  LG_CHECK(Int64At(adj, "_graphArDstIndex", 2) == 3);

  ARROW_ASSIGN_OR_RAISE(auto off0, reader->ReadOffsets("lane_link_lane", 0));
  LG_CHECK((off0 == std::vector<int64_t>{0, 2, 2, 5, 5}));
  ARROW_ASSIGN_OR_RAISE(auto off1, reader->ReadOffsets("lane_link_lane", 1));
  LG_CHECK((off1 == std::vector<int64_t>{0, 1, 2, 3, 7}));
  ARROW_ASSIGN_OR_RAISE(auto off2, reader->ReadOffsets("lane_link_lane", 2));
  LG_CHECK((off2 == std::vector<int64_t>{0, 0, 1}));

  ARROW_ASSIGN_OR_RAISE(auto eg,
                        reader->ReadEdgePropertyGroup("lane_link_lane", "identity", 0, 0));
  LG_CHECK(eg->num_rows() == 3);
  LG_CHECK((SchemaNames(eg) ==
            std::vector<std::string>{"link_id", "action", "action_label"}));
  LG_CHECK(Int64At(eg, "link_id", 0) == 7);
  LG_CHECK(Int64At(eg, "link_id", 1) == 3);
  LG_CHECK(Int64At(eg, "link_id", 2) == 10);
  LG_CHECK(Int32At(eg, "action", 2) == 2);
  LG_CHECK(StringAt(eg, "action_label", 2) == "turn_left");
  ARROW_ASSIGN_OR_RAISE(
      auto eg_proj,
      reader->ReadEdgePropertyGroup("lane_link_lane", "identity", 0, 0, {"action_label"}));
  LG_CHECK(SchemaNames(eg_proj) == std::vector<std::string>{"action_label"});
  LG_CHECK(StringAt(eg_proj, "action_label", 0) == "straight");

  // CSR traversal for every vertex.
  for (int64_t v = 0; v < 10; ++v) {
    ARROW_RETURN_NOT_OK(CheckOutVertex(*reader, rows, v));
  }
  // Vertex 7 spans two edge chunks (ec1 = 3 rows, ec2 = 1 row).
  {
    ARROW_ASSIGN_OR_RAISE(auto table, reader->GetOutEdges("lane_link_lane", 7));
    LG_CHECK(table->num_rows() == 4);
    LG_CHECK(Int64At(table, "link_id", 0) == 500);
    LG_CHECK(Int64At(table, "link_id", 1) == 42);
    LG_CHECK(Int64At(table, "link_id", 2) == 12);
    LG_CHECK(Int64At(table, "link_id", 3) == 333);
  }
  // Empty out-edges.
  {
    ARROW_ASSIGN_OR_RAISE(auto table, reader->GetOutEdges("lane_link_lane", 1));
    LG_CHECK(table->num_rows() == 0);
    LG_CHECK(table->num_columns() == 10);
    ARROW_ASSIGN_OR_RAISE(
        auto projected,
        reader->GetOutEdges("lane_link_lane", 1, {"identity"}, {"link_id"}, false));
    LG_CHECK(projected->num_rows() == 0);
    LG_CHECK(SchemaNames(projected) == std::vector<std::string>{"link_id"});
  }
  // Column / group projection on traversal.
  {
    ARROW_ASSIGN_OR_RAISE(
        auto table,
        reader->GetOutEdges("lane_link_lane", 2, {"identity"}, {"action_label"}));
    LG_CHECK((SchemaNames(table) ==
              std::vector<std::string>{"src", "dst", "action_label"}));
    LG_CHECK(table->num_rows() == 3);
    LG_CHECK(StringAt(table, "action_label", 0) == "turn_left");
    LG_CHECK(StringAt(table, "action_label", 1) == "u_turn");
    LG_CHECK(StringAt(table, "action_label", 2) == "turn_left");

    ARROW_ASSIGN_OR_RAISE(
        auto table2,
        reader->GetOutEdges("lane_link_lane", 2, {}, {"fg_lane_ids"}, false));
    LG_CHECK(SchemaNames(table2) == std::vector<std::string>{"fg_lane_ids"});
    LG_CHECK((ListInt64At(table2, "fg_lane_ids", 0) == std::vector<int64_t>{4}));
    LG_CHECK((ListInt64At(table2, "fg_lane_ids", 1) == std::vector<int64_t>{1}));
    LG_CHECK((ListInt64At(table2, "fg_lane_ids", 2) == std::vector<int64_t>{3}));
  }

  // Random access by link_id for every edge.
  for (const auto& r : rows) {
    ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadLink("lane_link_lane", r.link_id));
    LG_CHECK(table->num_rows() == 1);
    LG_CHECK(table->num_columns() == 10);
    ARROW_RETURN_NOT_OK(CheckFullRow(table, 0, r));
  }
  // Projection touches only the matching property group.
  {
    ARROW_ASSIGN_OR_RAISE(auto table,
                          reader->ReadLink("lane_link_lane", 42, {}, {"action"}, true));
    LG_CHECK((SchemaNames(table) == std::vector<std::string>{"src", "dst", "action"}));
    LG_CHECK(Int64At(table, "src", 0) == 7);
    LG_CHECK(Int64At(table, "dst", 0) == 9);
    LG_CHECK(Int32At(table, "action", 0) == 3);

    ARROW_ASSIGN_OR_RAISE(
        auto table2,
        reader->ReadLink("lane_link_lane", 42, {"geometry"}, {"points_xy"}, false));
    LG_CHECK(SchemaNames(table2) == std::vector<std::string>{"points_xy"});
    LG_CHECK((ListFloatAt(table2, "points_xy", 0) ==
              std::vector<float>{2, 2, 3, 3}));
  }
  // Locate mapping checks (CSR ordinal + vchunk prefix + edge chunks).
  {
    ARROW_ASSIGN_OR_RAISE(auto loc, reader->LocateByEdgeId("lane_link_lane", 3));
    LG_CHECK(loc.csr_ordinal == 1 && loc.vertex_chunk == 0 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 1);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 42));
    LG_CHECK(loc.csr_ordinal == 9 && loc.vertex_chunk == 1 && loc.edge_chunk == 1 &&
             loc.row_in_chunk == 1);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 500));
    LG_CHECK(loc.csr_ordinal == 8 && loc.vertex_chunk == 1 && loc.edge_chunk == 1 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 888));
    LG_CHECK(loc.csr_ordinal == 5 && loc.vertex_chunk == 1 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 333));
    LG_CHECK(loc.csr_ordinal == 11 && loc.vertex_chunk == 1 && loc.edge_chunk == 2 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 777));
    LG_CHECK(loc.csr_ordinal == 12 && loc.vertex_chunk == 2 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    LG_CHECK(!reader->LocateByEdgeId("lane_link_lane", 9999).ok());
    LG_CHECK(!reader->ReadLink("lane_link_lane", 9999).ok());
  }

  // Parquet fallback (no Arrow cache reads).
  {
    OpenOptions opt;
    opt.prefer_arrow_cache = false;
    ARROW_ASSIGN_OR_RAISE(auto pq, GraphReader::Open(dir, opt));
    ARROW_ASSIGN_OR_RAISE(auto table, pq->ReadLink("lane_link_lane", 333));
    const EdgeRow* expected = FindRow(rows, 333);
    LG_CHECK(expected != nullptr);
    ARROW_RETURN_NOT_OK(CheckFullRow(table, 0, *expected));
    ARROW_ASSIGN_OR_RAISE(auto table2, pq->GetOutEdges("lane_link_lane", 7));
    LG_CHECK(table2->num_rows() == 4);
    ARROW_ASSIGN_OR_RAISE(auto vg, pq->ReadVertexPropertyGroup("lane", "identity", 1));
    LG_CHECK(vg->num_rows() == 4);
    LG_CHECK(Int64At(vg, "lane_id", 0) == 104);
  }

  // Tiny / disabled Arrow table cache still yields identical results.
  for (int64_t cache_size : {int64_t{0}, int64_t{1}}) {
    OpenOptions opt;
    opt.arrow_table_cache_size = cache_size;
    ARROW_ASSIGN_OR_RAISE(auto cached, GraphReader::Open(dir, opt));
    for (int64_t id : {int64_t{3}, int64_t{777}, int64_t{3}, int64_t{42}}) {
      ARROW_ASSIGN_OR_RAISE(auto table, cached->ReadLink("lane_link_lane", id));
      const EdgeRow* expected = FindRow(rows, id);
      LG_CHECK(expected != nullptr);
      ARROW_RETURN_NOT_OK(CheckFullRow(table, 0, *expected));
    }
    ARROW_ASSIGN_OR_RAISE(auto out, cached->GetOutEdges("lane_link_lane", 7));
    LG_CHECK(out->num_rows() == 4);
  }
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: index modes (identity / dense, sorted covered by "basic")
// ---------------------------------------------------------------------------
arrow::Status TestIndexModes() {
  // identity: input already ordered by src and link_id = base + CSR ordinal.
  {
    const std::string dir = FreshDir("identity");
    std::vector<EdgeRow> rows = {
        MakeRow(0, 1, 100), MakeRow(0, 2, 101), MakeRow(1, 2, 102),
        MakeRow(2, 0, 103)};
    ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(2, 2, 2)));
    ARROW_ASSIGN_OR_RAISE(auto vs, writer->WriteVertexType("lane", MakeLaneTable(4)));
    (void)vs;
    ARROW_ASSIGN_OR_RAISE(auto es,
                          writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)));
    LG_CHECK(es.index_mode == "identity");
    ARROW_RETURN_NOT_OK(writer->Close());
    LG_CHECK(!fs::exists(fs::path(dir) / "edge/lane_link_lane/index"));
    ARROW_ASSIGN_OR_RAISE(GraphInfo loaded, LoadGraphInfo(dir));
    const EdgeIndexSpec& spec = loaded.edges[0].x_linkgar.index;
    LG_CHECK(spec.mode == "identity" && spec.base_id == 100 && spec.count == 4);
    LG_CHECK(spec.path.empty());

    ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
    ARROW_ASSIGN_OR_RAISE(auto loc, reader->LocateByEdgeId("lane_link_lane", 100));
    LG_CHECK(loc.csr_ordinal == 0 && loc.vertex_chunk == 0 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 102));
    LG_CHECK(loc.csr_ordinal == 2 && loc.vertex_chunk == 0 && loc.edge_chunk == 1 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 103));
    LG_CHECK(loc.csr_ordinal == 3 && loc.vertex_chunk == 1 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadLink("lane_link_lane", 102));
    LG_CHECK(Int64At(table, "src", 0) == 1 && Int64At(table, "dst", 0) == 2);
    ARROW_ASSIGN_OR_RAISE(table, reader->ReadLink("lane_link_lane", 103));
    LG_CHECK(Int64At(table, "src", 0) == 2 && Int64At(table, "dst", 0) == 0);
    LG_CHECK(!reader->LocateByEdgeId("lane_link_lane", 99).ok());
    LG_CHECK(!reader->LocateByEdgeId("lane_link_lane", 104).ok());
  }

  // dense: contiguous ids but CSR order differs from id order.
  {
    const std::string dir = FreshDir("dense");
    std::vector<EdgeRow> rows = {
        MakeRow(1, 0, 13), MakeRow(0, 1, 11), MakeRow(2, 3, 10),
        MakeRow(0, 2, 14), MakeRow(1, 2, 12)};
    ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(2, 3, 2)));
    ARROW_ASSIGN_OR_RAISE(auto vs, writer->WriteVertexType("lane", MakeLaneTable(4)));
    (void)vs;
    ARROW_ASSIGN_OR_RAISE(auto es,
                          writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)));
    LG_CHECK(es.index_mode == "dense");
    ARROW_RETURN_NOT_OK(writer->Close());
    const std::string index_rel =
        "edge/lane_link_lane/index/lane_link_lane_index.arrow";
    LG_CHECK(fs::exists(fs::path(dir) / index_rel));
    ARROW_ASSIGN_OR_RAISE(GraphInfo loaded, LoadGraphInfo(dir));
    const EdgeIndexSpec& spec = loaded.edges[0].x_linkgar.index;
    LG_CHECK(spec.mode == "dense" && spec.base_id == 10 && spec.count == 5);
    LG_CHECK(spec.path == index_rel);

    ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
    ARROW_ASSIGN_OR_RAISE(auto loc, reader->LocateByEdgeId("lane_link_lane", 10));
    LG_CHECK(loc.csr_ordinal == 4 && loc.vertex_chunk == 1 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 11));
    LG_CHECK(loc.csr_ordinal == 0 && loc.vertex_chunk == 0 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 12));
    LG_CHECK(loc.csr_ordinal == 3 && loc.vertex_chunk == 0 && loc.edge_chunk == 1 &&
             loc.row_in_chunk == 0);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 13));
    LG_CHECK(loc.csr_ordinal == 2 && loc.vertex_chunk == 0 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 2);
    ARROW_ASSIGN_OR_RAISE(loc, reader->LocateByEdgeId("lane_link_lane", 14));
    LG_CHECK(loc.csr_ordinal == 1 && loc.vertex_chunk == 0 && loc.edge_chunk == 0 &&
             loc.row_in_chunk == 1);
    for (const auto& r : rows) {
      ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadLink("lane_link_lane", r.link_id));
      LG_CHECK(Int64At(table, "src", 0) == r.src && Int64At(table, "dst", 0) == r.dst);
    }
    LG_CHECK(!reader->LocateByEdgeId("lane_link_lane", 9).ok());
    LG_CHECK(!reader->LocateByEdgeId("lane_link_lane", 15).ok());
  }
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: writer validation errors and recovery
// ---------------------------------------------------------------------------
arrow::Status TestWriterErrors() {
  const std::string dir = FreshDir("errors");
  {
    WriteOptions bad_opts;
    bad_opts.parquet_compression = "gzip";
    LG_CHECK(!GraphWriter::Create(dir, MakeHdmapInfo(2, 2, 2), bad_opts).ok());
  }
  {
    GraphInfo bad = MakeHdmapInfo(2, 2, 2);
    bad.edges[0].x_linkgar.primary_key = "missing";
    LG_CHECK(!GraphWriter::Create(dir, bad).ok());
  }

  ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(2, 2, 2)));
  ARROW_ASSIGN_OR_RAISE(auto vs, writer->WriteVertexType("lane", MakeLaneTable(4)));
  (void)vs;

  const std::vector<EdgeRow> good2 = {MakeRow(0, 1, 1), MakeRow(2, 3, 2)};

  // Missing property column.
  {
    std::vector<EdgeRow> rows = {MakeRow(0, 1, 1)};
    auto full = MakeEdgeTable(rows);
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (int i = 0; i < full->num_columns(); ++i) {
      if (full->schema()->field(i)->name() == "length") continue;
      arrays.push_back(full->column(i)->chunk(0));
    }
    auto missing = MakeTable({"src", "dst", "link_id", "action", "action_label",
                              "fg_lane_ids", "bg_lane_ids", "is_virtual", "points_xy"},
                             arrays);
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", missing).ok());
  }
  // Wrong property type.
  {
    auto t = MakeTable({"src", "dst", "link_id", "action", "action_label", "fg_lane_ids",
                        "bg_lane_ids", "is_virtual", "points_xy", "length"},
                       {Int64ArrayFromVector({0}), Int64ArrayFromVector({1}),
                        Int64ArrayFromVector({1}), Int64ArrayFromVector({0}),
                        StringArrayFromVector({"x"}), Int64ListArrayFromVectors({{}}),
                        Int64ListArrayFromVectors({{}}), BoolArrayFromVector({0}),
                        FloatListArrayFromVectors({{0, 0}}), DoubleArrayFromVector({1.0})});
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", t).ok());
  }
  // Unexpected column.
  {
    std::vector<EdgeRow> rows = {MakeRow(0, 1, 1)};
    auto full = MakeEdgeTable(rows);
    std::vector<std::string> names;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (int i = 0; i < full->num_columns(); ++i) {
      names.push_back(full->schema()->field(i)->name());
      arrays.push_back(full->column(i)->chunk(0));
    }
    names.push_back("extra");
    arrays.push_back(Int64ArrayFromVector({42}));
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", MakeTable(names, arrays)).ok());
  }
  // Duplicate primary keys.
  {
    std::vector<EdgeRow> rows = {MakeRow(0, 1, 5), MakeRow(0, 2, 5)};
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)).ok());
  }
  // Out-of-range endpoints.
  {
    std::vector<EdgeRow> rows = {MakeRow(0, 4, 9)};
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)).ok());
  }
  {
    std::vector<EdgeRow> rows = {MakeRow(4, 0, 9)};
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)).ok());
  }
  // Null primary key.
  {
    arrow::Int64Builder id_builder;
    ARROW_RETURN_NOT_OK(id_builder.Append(7));
    ARROW_RETURN_NOT_OK(id_builder.AppendNull());
    std::shared_ptr<arrow::Array> id_array;
    ARROW_RETURN_NOT_OK(id_builder.Finish(&id_array));
    auto t = MakeTable(
        {"src", "dst", "link_id", "action", "action_label", "fg_lane_ids", "bg_lane_ids",
         "is_virtual", "points_xy", "length"},
        {Int64ArrayFromVector({0, 1}), Int64ArrayFromVector({1, 2}), id_array,
         Int32ArrayFromVector({0, 0}), StringArrayFromVector({"x", "x"}),
         Int64ListArrayFromVectors({{}, {}}), Int64ListArrayFromVectors({{}, {}}),
         BoolArrayFromVector({0, 0}), FloatListArrayFromVectors({{0, 0}, {0, 0}}),
         DoubleArrayFromVector({1.0, 1.0})});
    LG_CHECK(!writer->WriteEdgeType("lane_link_lane", t).ok());
  }
  // Unknown edge / vertex types.
  {
    LG_CHECK(!writer->WriteEdgeType("nope", MakeEdgeTable(good2)).ok());
    LG_CHECK(!writer->WriteVertexType("nope", MakeLaneTable(2)).ok());
  }
  // Vertex validation: missing column / wrong type / unexpected column.
  {
    auto t = MakeTable({"lane_id", "speed_limit", "name", "points_xy"},
                       {Int64ArrayFromVector({1}), FloatArrayFromVector({1.0f}),
                        StringArrayFromVector({"x"}), FloatListArrayFromVectors({{0, 0}})});
    LG_CHECK(!writer->WriteVertexType("lane", t).ok());
    auto t2 = MakeTable({"lane_id", "speed_limit", "name", "points_xy", "length"},
                        {Int64ArrayFromVector({1}), DoubleArrayFromVector({1.0}),
                         StringArrayFromVector({"x"}), FloatListArrayFromVectors({{0, 0}}),
                         DoubleArrayFromVector({1.0})});
    LG_CHECK(!writer->WriteVertexType("lane", t2).ok());
    auto t3 = MakeTable({"lane_id", "speed_limit", "name", "points_xy", "length", "x"},
                        {Int64ArrayFromVector({1}), FloatArrayFromVector({1.0f}),
                         StringArrayFromVector({"x"}), FloatListArrayFromVectors({{0, 0}}),
                         DoubleArrayFromVector({1.0}), Int64ArrayFromVector({1})});
    LG_CHECK(!writer->WriteVertexType("lane", t3).ok());
  }

  // Writer recovers after failed writes: a valid write replaces chunk files.
  ARROW_ASSIGN_OR_RAISE(auto es,
                        writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(good2)));
  LG_CHECK(es.num_vertices_or_edges == 2);
  ARROW_RETURN_NOT_OK(writer->Close());
  ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
  ARROW_ASSIGN_OR_RAISE(auto te, reader->TotalEdges("lane_link_lane"));
  LG_CHECK(te == 2);
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadLink("lane_link_lane", 2));
  LG_CHECK(Int64At(table, "src", 0) == 2 && Int64At(table, "dst", 0) == 3);
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Test: write options, empty edge type, metadata edge cases
// ---------------------------------------------------------------------------
arrow::Status TestOptionsAndEmpty() {
  // No Arrow cache + zstd compression.
  {
    const std::string dir = FreshDir("no_arrow");
    WriteOptions opt;
    opt.write_arrow_cache = false;
    opt.parquet_compression = "zstd";
    ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(2, 2, 2), opt));
    ARROW_ASSIGN_OR_RAISE(auto vs, writer->WriteVertexType("lane", MakeLaneTable(3)));
    LG_CHECK(vs.parquet_files == 4);
    LG_CHECK(vs.arrow_files == 0 && vs.arrow_bytes == 0);
    std::vector<EdgeRow> rows = {MakeRow(0, 1, 11), MakeRow(1, 2, 22)};
    ARROW_ASSIGN_OR_RAISE(auto es,
                          writer->WriteEdgeType("lane_link_lane", MakeEdgeTable(rows)));
    // The edge_id index sidecar is always Arrow IPC, even without the cache.
    LG_CHECK(es.arrow_files == 1);
    LG_CHECK(es.index_mode == "sorted");
    ARROW_RETURN_NOT_OK(writer->Close());
    LG_CHECK(!fs::exists(fs::path(dir) / "arrow"));
    ARROW_ASSIGN_OR_RAISE(GraphInfo loaded, LoadGraphInfo(dir));
    LG_CHECK(loaded.x_linkgar.arrow_cache_root.empty());
    ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
    ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadLink("lane_link_lane", 22));
    LG_CHECK(Int64At(table, "src", 0) == 1 && Int64At(table, "dst", 0) == 2);
  }

  // Edge type with zero edges.
  {
    const std::string dir = FreshDir("empty");
    ARROW_ASSIGN_OR_RAISE(auto writer, GraphWriter::Create(dir, MakeHdmapInfo(2, 2, 2)));
    ARROW_ASSIGN_OR_RAISE(auto vs, writer->WriteVertexType("lane", MakeLaneTable(3)));
    (void)vs;
    ARROW_ASSIGN_OR_RAISE(auto es,
                          writer->WriteEdgeType("lane_link_lane", MakeEdgeTable({})));
    LG_CHECK(es.num_vertices_or_edges == 0);
    LG_CHECK(es.index_mode == "identity");
    ARROW_RETURN_NOT_OK(writer->Close());
    ARROW_ASSIGN_OR_RAISE(GraphInfo loaded, LoadGraphInfo(dir));
    const EdgeIndexSpec& spec = loaded.edges[0].x_linkgar.index;
    LG_CHECK(spec.mode == "identity" && spec.count == 0 && spec.base_id == 0);
    ARROW_ASSIGN_OR_RAISE(auto reader, GraphReader::Open(dir));
    ARROW_ASSIGN_OR_RAISE(auto te, reader->TotalEdges("lane_link_lane"));
    LG_CHECK(te == 0);
    ARROW_ASSIGN_OR_RAISE(auto counts, reader->EdgeCountsPerVertexChunk("lane_link_lane"));
    LG_CHECK((counts == std::vector<int64_t>{0, 0}));
    ARROW_ASSIGN_OR_RAISE(auto table, reader->GetOutEdges("lane_link_lane", 0));
    LG_CHECK(table->num_rows() == 0 && table->num_columns() == 10);
    LG_CHECK(!reader->ReadLink("lane_link_lane", 5).ok());
  }

  // Error handling on missing datasets / bad arguments.
  {
    LG_CHECK(!GraphReader::Open((fs::path(g_data_dir) / "does_not_exist").string()).ok());
    ARROW_ASSIGN_OR_RAISE(auto reader,
                          GraphReader::Open((fs::path(g_data_dir) / "basic").string()));
    LG_CHECK(!reader->ReadLink("nope", 1).ok());
    LG_CHECK(!reader->GetOutEdges("nope", 0).ok());
    LG_CHECK(!reader->GetOutEdges("lane_link_lane", 1000).ok());
    LG_CHECK(!reader->ReadLink("lane_link_lane", 42, {"nope"}, {}).ok());
    LG_CHECK(!reader->ReadLink("lane_link_lane", 42, {}, {"nope"}).ok());
    LG_CHECK(!reader->VertexCount("nope").ok());
    LG_CHECK(!reader->TotalEdges("nope").ok());
    LG_CHECK(!reader->ReadVertexPropertyGroup("lane", "nope", 0).ok());
    LG_CHECK(!reader->ReadEdgePropertyGroup("lane_link_lane", "nope", 0, 0).ok());
  }
  return arrow::Status::OK();
}

}  // namespace
}  // namespace linkgar

int main(int argc, char** argv) {
  using namespace linkgar;
  g_data_dir = argc > 1 ? argv[1] : "test_data";
  std::filesystem::create_directories(g_data_dir);

  struct TestCase {
    const char* name;
    arrow::Status (*fn)();
  };
  const std::vector<TestCase> tests = {
      {"yaml_roundtrip", TestYaml},
      {"metadata_roundtrip_and_validation", TestMetadata},
      {"write_read_basic", TestWriteReadBasic},
      {"index_modes", TestIndexModes},
      {"writer_errors", TestWriterErrors},
      {"options_and_empty", TestOptionsAndEmpty},
  };

  int failed = 0;
  for (const auto& test : tests) {
    const arrow::Status status = test.fn();
    if (status.ok()) {
      std::cout << "[PASS] " << test.name << "\n";
    } else {
      ++failed;
      std::cout << "[FAIL] " << test.name << ": " << status.ToString() << "\n";
    }
  }
  if (failed == 0) {
    std::cout << "All " << tests.size() << " tests passed\n";
    return 0;
  }
  std::cout << failed << " test(s) failed\n";
  return 1;
}
