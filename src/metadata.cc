#include "linkgar/metadata.h"

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <set>
#include <sstream>
#include <stdexcept>

#include "linkgar/types.h"

namespace linkgar {

namespace fs = std::filesystem;

// ---------------------------------------------------------------------------
// Path helpers
// ---------------------------------------------------------------------------
std::string JoinPath(const std::string& a, const std::string& b) {
  if (a.empty()) return b;
  if (b.empty()) return a;
  const bool a_slash = a.back() == '/';
  const bool b_slash = b.front() == '/';
  if (a_slash && b_slash) return a + b.substr(1);
  if (!a_slash && !b_slash) return a + "/" + b;
  return a + b;
}

std::string EnsureTrailingSlash(std::string path) {
  if (!path.empty() && path.back() != '/') path.push_back('/');
  return path;
}

std::string StripTrailingSlash(std::string path) {
  while (!path.empty() && path.back() == '/') path.pop_back();
  return path;
}

// ---------------------------------------------------------------------------
// Model helper methods
// ---------------------------------------------------------------------------
bool AdjacentList::IsOrderedBySource() const {
  if (!ordered) return false;
  return aligned_by == "src" || aligned_by == "source" || aligned_by == "SRC" ||
         aligned_by == "SOURCE";
}

std::string AdjacentList::TypeName() const {
  std::string aligned;
  if (aligned_by == "src" || aligned_by == "source") {
    aligned = "source";
  } else if (aligned_by == "dst" || aligned_by == "dest" ||
             aligned_by == "destination") {
    aligned = "dest";
  } else {
    aligned = aligned_by;
  }
  return (ordered ? "ordered_by_" : "unordered_by_") + aligned;
}

std::string VertexInfo::PropertyGroupChunkPath(const PropertyGroup& group,
                                               int64_t chunk) const {
  return EnsureTrailingSlash(JoinPath(prefix, group.prefix)) + "chunk" +
         std::to_string(chunk);
}

std::string VertexInfo::VertexCountPath() const {
  return EnsureTrailingSlash(prefix) + "vertex_count";
}

const PropertyGroup* VertexInfo::FindPropertyGroup(const std::string& group_name) const {
  const std::string wanted = StripTrailingSlash(group_name);
  for (const auto& group : property_groups) {
    if (StripTrailingSlash(group.prefix) == wanted) return &group;
  }
  return nullptr;
}

const Property* VertexInfo::FindProperty(const std::string& name) const {
  for (const auto& group : property_groups) {
    for (const auto& property : group.properties) {
      if (property.name == name) return &property;
    }
  }
  return nullptr;
}

std::string EdgeInfo::DisplayName() const {
  return src_type + " -[" + edge_type + "]-> " + dst_type;
}

const AdjacentList* EdgeInfo::OrderedBySourceAdj() const {
  for (const auto& adj : adj_lists) {
    if (adj.IsOrderedBySource()) return &adj;
  }
  return nullptr;
}

std::string EdgeInfo::AdjPrefix() const {
  const AdjacentList* adj = OrderedBySourceAdj();
  if (adj != nullptr && !adj->prefix.empty()) return EnsureTrailingSlash(adj->prefix);
  return "ordered_by_source/";
}

std::string EdgeInfo::AdjListChunkPath(int64_t vertex_chunk, int64_t edge_chunk) const {
  const std::string adj_dir = EnsureTrailingSlash(JoinPath(prefix, AdjPrefix()));
  return adj_dir + "adj_list/part" + std::to_string(vertex_chunk) + "/chunk" +
         std::to_string(edge_chunk);
}

std::string EdgeInfo::OffsetChunkPath(int64_t vertex_chunk) const {
  const std::string adj_dir = EnsureTrailingSlash(JoinPath(prefix, AdjPrefix()));
  return adj_dir + "offset/chunk" + std::to_string(vertex_chunk);
}

std::string EdgeInfo::PropertyGroupChunkPath(const PropertyGroup& group,
                                             int64_t vertex_chunk,
                                             int64_t edge_chunk) const {
  const std::string adj_dir = EnsureTrailingSlash(JoinPath(prefix, AdjPrefix()));
  const std::string group_dir = EnsureTrailingSlash(JoinPath(adj_dir, group.prefix));
  return group_dir + "part" + std::to_string(vertex_chunk) + "/chunk" +
         std::to_string(edge_chunk);
}

std::string EdgeInfo::EdgeCountPath(int64_t vertex_chunk) const {
  const std::string adj_dir = EnsureTrailingSlash(JoinPath(prefix, AdjPrefix()));
  return adj_dir + "edge_count" + std::to_string(vertex_chunk);
}

std::string EdgeInfo::VertexCountPath() const {
  const std::string adj_dir = EnsureTrailingSlash(JoinPath(prefix, AdjPrefix()));
  return adj_dir + "vertex_count";
}

const PropertyGroup* EdgeInfo::FindPropertyGroup(const std::string& group_name) const {
  const std::string wanted = StripTrailingSlash(group_name);
  for (const auto& group : property_groups) {
    if (StripTrailingSlash(group.prefix) == wanted) return &group;
  }
  return nullptr;
}

const Property* EdgeInfo::FindProperty(const std::string& name) const {
  for (const auto& group : property_groups) {
    for (const auto& property : group.properties) {
      if (property.name == name) return &property;
    }
  }
  return nullptr;
}

const VertexInfo* GraphInfo::FindVertex(const std::string& type) const {
  for (const auto& v : vertices) {
    if (v.type == type) return &v;
  }
  return nullptr;
}

VertexInfo* GraphInfo::FindVertexMutable(const std::string& type) {
  for (auto& v : vertices) {
    if (v.type == type) return &v;
  }
  return nullptr;
}

const EdgeInfo* GraphInfo::FindEdge(const std::string& edge_type) const {
  for (const auto& e : edges) {
    if (e.edge_type == edge_type) return &e;
  }
  return nullptr;
}

const EdgeInfo* GraphInfo::FindEdge(const std::string& src_type,
                                    const std::string& edge_type,
                                    const std::string& dst_type) const {
  for (const auto& e : edges) {
    if (e.src_type == src_type && e.edge_type == edge_type && e.dst_type == dst_type) {
      return &e;
    }
  }
  return nullptr;
}

EdgeInfo* GraphInfo::FindEdgeMutable(const std::string& edge_type) {
  for (auto& e : edges) {
    if (e.edge_type == edge_type) return &e;
  }
  return nullptr;
}

// ---------------------------------------------------------------------------
// YAML parse helpers
// ---------------------------------------------------------------------------
namespace {

arrow::Result<std::string> NodeString(const YamlNode& node, const std::string& key,
                                      const std::string& ctx, bool required,
                                      const std::string& default_value = "") {
  if (!node.IsMap()) return arrow::Status::Invalid(ctx, ": expected a mapping");
  const YamlNode& value = node[key];
  if (value.IsNull()) {
    if (required) return arrow::Status::Invalid(ctx, ": missing required key '", key, "'");
    return default_value;
  }
  if (!value.IsScalar()) {
    return arrow::Status::Invalid(ctx, ": key '", key, "' must be a scalar");
  }
  return value.AsString();
}

arrow::Result<int64_t> NodeInt64(const YamlNode& node, const std::string& key,
                                 const std::string& ctx, bool required,
                                 int64_t default_value = 0) {
  if (!node.IsMap()) return arrow::Status::Invalid(ctx, ": expected a mapping");
  const YamlNode& value = node[key];
  if (value.IsNull()) {
    if (required) return arrow::Status::Invalid(ctx, ": missing required key '", key, "'");
    return default_value;
  }
  if (!value.IsScalar()) {
    return arrow::Status::Invalid(ctx, ": key '", key, "' must be an integer scalar");
  }
  try {
    return value.AsInt64();
  } catch (const std::exception& e) {
    return arrow::Status::Invalid(ctx, ": key '", key, "' is not an integer: ", e.what());
  }
}

arrow::Result<bool> NodeBool(const YamlNode& node, const std::string& key,
                             const std::string& ctx, bool required,
                             bool default_value = false) {
  if (!node.IsMap()) return arrow::Status::Invalid(ctx, ": expected a mapping");
  const YamlNode& value = node[key];
  if (value.IsNull()) {
    if (required) return arrow::Status::Invalid(ctx, ": missing required key '", key, "'");
    return default_value;
  }
  if (!value.IsScalar()) {
    return arrow::Status::Invalid(ctx, ": key '", key, "' must be a boolean scalar");
  }
  try {
    return value.AsBool();
  } catch (const std::exception& e) {
    return arrow::Status::Invalid(ctx, ": key '", key, "' is not a boolean: ", e.what());
  }
}

arrow::Result<Property> ParsePropertyNode(const YamlNode& node, const std::string& ctx) {
  if (!node.IsMap()) {
    return arrow::Status::Invalid(ctx, ": property entries must be mappings");
  }
  Property property;
  ARROW_ASSIGN_OR_RAISE(property.name, NodeString(node, "name", ctx, true));
  ARROW_ASSIGN_OR_RAISE(property.data_type, NodeString(node, "data_type", ctx, true));
  ARROW_ASSIGN_OR_RAISE(property.is_primary,
                        NodeBool(node, "is_primary", ctx, false, false));
  ARROW_ASSIGN_OR_RAISE(property.is_nullable,
                        NodeBool(node, "is_nullable", ctx, false, true));
  if (property.name.empty()) {
    return arrow::Status::Invalid(ctx, ": property name must not be empty");
  }
  ARROW_RETURN_NOT_OK(ValidateDataTypeName(property.data_type));
  return property;
}

arrow::Result<std::vector<PropertyGroup>> ParsePropertyGroupsNode(
    const YamlNode& parent, const std::string& ctx) {
  std::vector<PropertyGroup> groups;
  const YamlNode& pgs = parent["property_groups"];
  if (pgs.IsNull()) return groups;
  if (!pgs.IsSeq()) {
    return arrow::Status::Invalid(ctx, ": 'property_groups' must be a sequence");
  }
  for (size_t i = 0; i < pgs.seq_items().size(); ++i) {
    const YamlNode& pg_node = pgs.seq_items()[i];
    const std::string pg_ctx = ctx + ".property_groups[" + std::to_string(i) + "]";
    if (!pg_node.IsMap()) {
      return arrow::Status::Invalid(pg_ctx, ": must be a mapping");
    }
    PropertyGroup group;
    ARROW_ASSIGN_OR_RAISE(group.prefix,
                          NodeString(pg_node, "prefix", pg_ctx, false, ""));
    ARROW_ASSIGN_OR_RAISE(group.file_type,
                          NodeString(pg_node, "file_type", pg_ctx, false, "parquet"));
    const YamlNode& props = pg_node["properties"];
    if (!props.IsSeq() || props.seq_items().empty()) {
      return arrow::Status::Invalid(pg_ctx,
                                    ": 'properties' must be a non-empty sequence");
    }
    for (size_t j = 0; j < props.seq_items().size(); ++j) {
      ARROW_ASSIGN_OR_RAISE(
          Property property,
          ParsePropertyNode(props.seq_items()[j],
                            pg_ctx + ".properties[" + std::to_string(j) + "]"));
      group.properties.push_back(std::move(property));
    }
    groups.push_back(std::move(group));
  }
  return groups;
}

YamlNode DumpPropertyGroupsNode(const std::vector<PropertyGroup>& groups) {
  YamlNode pgs = YamlNode::Seq();
  for (const auto& group : groups) {
    YamlNode pg = YamlNode::Map();
    if (!group.prefix.empty()) {
      pg.Set("prefix", YamlNode::Scalar(group.prefix));
    }
    pg.Set("file_type", YamlNode::Scalar(group.file_type));
    YamlNode props = YamlNode::Seq();
    for (const auto& property : group.properties) {
      YamlNode p = YamlNode::Map();
      p.Set("name", YamlNode::Scalar(property.name));
      p.Set("data_type", YamlNode::Scalar(property.data_type));
      p.Set("is_primary", YamlNode::Plain(property.is_primary ? "true" : "false"));
      p.Set("is_nullable", YamlNode::Plain(property.is_nullable ? "true" : "false"));
      props.Push(std::move(p));
    }
    pg.Set("properties", std::move(props));
    pgs.Push(std::move(pg));
  }
  return pgs;
}

arrow::Status ValidatePropertyGroups(const std::vector<PropertyGroup>& groups,
                                     const std::string& ctx) {
  if (groups.empty()) {
    return arrow::Status::Invalid(ctx, ": at least one property group is required");
  }
  std::set<std::string> names;
  std::set<std::string> prefixes;
  for (const auto& group : groups) {
    if (group.file_type != "parquet") {
      return arrow::Status::Invalid(ctx, ": unsupported property group file_type '",
                                    group.file_type, "' (only parquet is supported)");
    }
    const std::string effective_prefix = StripTrailingSlash(group.prefix);
    if (!prefixes.insert(effective_prefix).second) {
      return arrow::Status::Invalid(ctx, ": duplicate property group prefix '",
                                    group.prefix, "'");
    }
    if (group.properties.empty()) {
      return arrow::Status::Invalid(ctx, ": property group '", group.prefix,
                                    "' has no properties");
    }
    for (const auto& property : group.properties) {
      if (property.name.empty()) {
        return arrow::Status::Invalid(ctx, ": empty property name");
      }
      if (!names.insert(property.name).second) {
        return arrow::Status::Invalid(ctx, ": duplicate property name '", property.name,
                                      "'");
      }
      ARROW_RETURN_NOT_OK(ValidateDataTypeName(property.data_type));
    }
  }
  return arrow::Status::OK();
}

arrow::Result<EdgeExtra> ParseEdgeExtra(const YamlNode& node, const std::string& ctx) {
  EdgeExtra extra;
  if (node.IsNull()) return extra;
  if (!node.IsMap()) return arrow::Status::Invalid(ctx, ".x_linkgar must be a mapping");
  ARROW_ASSIGN_OR_RAISE(extra.version, NodeString(node, "version", ctx, false, ""));
  ARROW_ASSIGN_OR_RAISE(extra.edge_primary,
                        NodeBool(node, "edge_primary", ctx, false, false));
  ARROW_ASSIGN_OR_RAISE(extra.primary_key, NodeString(node, "primary_key", ctx, false, ""));
  const YamlNode& idx = node["index"];
  if (!idx.IsNull()) {
    if (!idx.IsMap()) {
      return arrow::Status::Invalid(ctx, ".x_linkgar.index must be a mapping");
    }
    const std::string idx_ctx = ctx + ".x_linkgar.index";
    ARROW_ASSIGN_OR_RAISE(extra.index.mode, NodeString(idx, "mode", idx_ctx, true));
    ARROW_ASSIGN_OR_RAISE(extra.index.base_id,
                          NodeInt64(idx, "base_id", idx_ctx, false, 0));
    ARROW_ASSIGN_OR_RAISE(extra.index.count,
                          NodeInt64(idx, "count", idx_ctx, false, 0));
    ARROW_ASSIGN_OR_RAISE(extra.index.file_type,
                          NodeString(idx, "file_type", idx_ctx, false, "arrow"));
    ARROW_ASSIGN_OR_RAISE(extra.index.path, NodeString(idx, "path", idx_ctx, false, ""));
  }
  return extra;
}

YamlNode DumpEdgeExtra(const EdgeExtra& extra) {
  YamlNode x = YamlNode::Map();
  if (!extra.version.empty()) x.Set("version", YamlNode::Scalar(extra.version));
  x.Set("edge_primary", YamlNode::Plain(extra.edge_primary ? "true" : "false"));
  if (!extra.primary_key.empty()) {
    x.Set("primary_key", YamlNode::Scalar(extra.primary_key));
  }
  if (!extra.index.mode.empty()) {
    YamlNode idx = YamlNode::Map();
    idx.Set("mode", YamlNode::Scalar(extra.index.mode));
    if (extra.index.mode == "identity" || extra.index.mode == "dense") {
      idx.Set("base_id", YamlNode::Plain(std::to_string(extra.index.base_id)));
    }
    idx.Set("count", YamlNode::Plain(std::to_string(extra.index.count)));
    idx.Set("file_type", YamlNode::Scalar(extra.index.file_type));
    if (!extra.index.path.empty()) {
      idx.Set("path", YamlNode::Scalar(extra.index.path));
    }
    x.Set("index", std::move(idx));
  }
  return x;
}

arrow::Result<GraphExtra> ParseGraphExtra(const YamlNode& node, const std::string& ctx) {
  GraphExtra extra;
  if (node.IsNull()) return extra;
  if (!node.IsMap()) return arrow::Status::Invalid(ctx, ".x_linkgar must be a mapping");
  ARROW_ASSIGN_OR_RAISE(extra.version, NodeString(node, "version", ctx, false, ""));
  ARROW_ASSIGN_OR_RAISE(extra.arrow_cache_root,
                        NodeString(node, "arrow_cache_root", ctx, false, ""));
  return extra;
}

YamlNode DumpGraphExtra(const GraphExtra& extra) {
  YamlNode x = YamlNode::Map();
  if (!extra.version.empty()) x.Set("version", YamlNode::Scalar(extra.version));
  if (!extra.arrow_cache_root.empty()) {
    x.Set("arrow_cache_root", YamlNode::Scalar(extra.arrow_cache_root));
  }
  return x;
}

}  // namespace

// ---------------------------------------------------------------------------
// VertexInfo
// ---------------------------------------------------------------------------
arrow::Result<VertexInfo> ParseVertexInfoYaml(const std::string& text) {
  ARROW_ASSIGN_OR_RAISE(YamlNode root, ParseYaml(text));
  const std::string ctx = "vertex info";
  if (!root.IsMap()) return arrow::Status::Invalid(ctx, ": expected a top-level mapping");
  VertexInfo info;
  ARROW_ASSIGN_OR_RAISE(info.type, NodeString(root, "type", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.chunk_size, NodeInt64(root, "chunk_size", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.prefix, NodeString(root, "prefix", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.version, NodeString(root, "version", ctx, false, "gar/v1"));
  ARROW_ASSIGN_OR_RAISE(info.property_groups, ParsePropertyGroupsNode(root, ctx));
  ARROW_RETURN_NOT_OK(ValidateVertexInfo(info));
  return info;
}

std::string DumpVertexInfoYaml(const VertexInfo& info) {
  YamlNode root = YamlNode::Map();
  root.Set("type", YamlNode::Scalar(info.type));
  root.Set("chunk_size", YamlNode::Plain(std::to_string(info.chunk_size)));
  root.Set("prefix", YamlNode::Scalar(info.prefix));
  root.Set("property_groups", DumpPropertyGroupsNode(info.property_groups));
  root.Set("version", YamlNode::Scalar(info.version));
  return DumpYaml(root);
}

arrow::Status ValidateVertexInfo(const VertexInfo& info) {
  if (info.type.empty()) return arrow::Status::Invalid("vertex type must not be empty");
  if (info.chunk_size <= 0) return arrow::Status::Invalid("vertex chunk_size must be > 0");
  if (info.prefix.empty()) return arrow::Status::Invalid("vertex prefix must not be empty");
  return ValidatePropertyGroups(info.property_groups, "vertex '" + info.type + "'");
}

// ---------------------------------------------------------------------------
// EdgeInfo
// ---------------------------------------------------------------------------
arrow::Result<EdgeInfo> ParseEdgeInfoYaml(const std::string& text) {
  ARROW_ASSIGN_OR_RAISE(YamlNode root, ParseYaml(text));
  const std::string ctx = "edge info";
  if (!root.IsMap()) return arrow::Status::Invalid(ctx, ": expected a top-level mapping");
  EdgeInfo info;
  ARROW_ASSIGN_OR_RAISE(info.src_type, NodeString(root, "src_type", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.edge_type, NodeString(root, "edge_type", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.dst_type, NodeString(root, "dst_type", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.chunk_size, NodeInt64(root, "chunk_size", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.src_chunk_size,
                        NodeInt64(root, "src_chunk_size", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.dst_chunk_size,
                        NodeInt64(root, "dst_chunk_size", ctx, false, info.src_chunk_size));
  ARROW_ASSIGN_OR_RAISE(info.directed, NodeBool(root, "directed", ctx, false, true));
  ARROW_ASSIGN_OR_RAISE(info.prefix, NodeString(root, "prefix", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.version, NodeString(root, "version", ctx, false, "gar/v1"));

  const YamlNode& adj_lists = root["adj_lists"];
  if (!adj_lists.IsSeq() || adj_lists.seq_items().empty()) {
    return arrow::Status::Invalid(ctx, ": 'adj_lists' must be a non-empty sequence");
  }
  for (size_t i = 0; i < adj_lists.seq_items().size(); ++i) {
    const YamlNode& adj_node = adj_lists.seq_items()[i];
    const std::string adj_ctx = ctx + ".adj_lists[" + std::to_string(i) + "]";
    if (!adj_node.IsMap()) return arrow::Status::Invalid(adj_ctx, ": must be a mapping");
    AdjacentList adj;
    ARROW_ASSIGN_OR_RAISE(adj.ordered, NodeBool(adj_node, "ordered", adj_ctx, true));
    ARROW_ASSIGN_OR_RAISE(adj.aligned_by,
                          NodeString(adj_node, "aligned_by", adj_ctx, true));
    ARROW_ASSIGN_OR_RAISE(adj.file_type,
                          NodeString(adj_node, "file_type", adj_ctx, false, "parquet"));
    ARROW_ASSIGN_OR_RAISE(adj.prefix, NodeString(adj_node, "prefix", adj_ctx, false, ""));
    info.adj_lists.push_back(std::move(adj));
  }
  ARROW_ASSIGN_OR_RAISE(info.property_groups, ParsePropertyGroupsNode(root, ctx));
  ARROW_ASSIGN_OR_RAISE(info.x_linkgar, ParseEdgeExtra(root["x_linkgar"], ctx));
  ARROW_RETURN_NOT_OK(ValidateEdgeInfo(info));
  return info;
}

std::string DumpEdgeInfoYaml(const EdgeInfo& info) {
  YamlNode root = YamlNode::Map();
  root.Set("src_type", YamlNode::Scalar(info.src_type));
  root.Set("edge_type", YamlNode::Scalar(info.edge_type));
  root.Set("dst_type", YamlNode::Scalar(info.dst_type));
  root.Set("chunk_size", YamlNode::Plain(std::to_string(info.chunk_size)));
  root.Set("src_chunk_size", YamlNode::Plain(std::to_string(info.src_chunk_size)));
  root.Set("dst_chunk_size", YamlNode::Plain(std::to_string(info.dst_chunk_size)));
  root.Set("directed", YamlNode::Plain(info.directed ? "true" : "false"));
  root.Set("prefix", YamlNode::Scalar(info.prefix));
  YamlNode adj_lists = YamlNode::Seq();
  for (const auto& adj : info.adj_lists) {
    YamlNode adj_node = YamlNode::Map();
    adj_node.Set("ordered", YamlNode::Plain(adj.ordered ? "true" : "false"));
    adj_node.Set("aligned_by", YamlNode::Scalar(adj.aligned_by));
    if (!adj.prefix.empty()) {
      adj_node.Set("prefix", YamlNode::Scalar(adj.prefix));
    }
    adj_node.Set("file_type", YamlNode::Scalar(adj.file_type));
    adj_lists.Push(std::move(adj_node));
  }
  root.Set("adj_lists", std::move(adj_lists));
  root.Set("property_groups", DumpPropertyGroupsNode(info.property_groups));
  root.Set("version", YamlNode::Scalar(info.version));
  if (info.x_linkgar.edge_primary || !info.x_linkgar.version.empty() ||
      !info.x_linkgar.index.mode.empty()) {
    root.Set("x_linkgar", DumpEdgeExtra(info.x_linkgar));
  }
  return DumpYaml(root);
}

arrow::Status ValidateEdgeInfo(const EdgeInfo& info) {
  if (info.src_type.empty() || info.edge_type.empty() || info.dst_type.empty()) {
    return arrow::Status::Invalid("edge src_type/edge_type/dst_type must not be empty");
  }
  if (info.chunk_size <= 0) return arrow::Status::Invalid("edge chunk_size must be > 0");
  if (info.src_chunk_size <= 0 || info.dst_chunk_size <= 0) {
    return arrow::Status::Invalid("edge src_chunk_size/dst_chunk_size must be > 0");
  }
  if (info.prefix.empty()) return arrow::Status::Invalid("edge prefix must not be empty");
  if (info.adj_lists.empty()) {
    return arrow::Status::Invalid("edge '", info.DisplayName(),
                                  "' must declare at least one adj_list");
  }
  bool has_ordered_by_source = false;
  for (const auto& adj : info.adj_lists) {
    if (adj.file_type != "parquet") {
      return arrow::Status::Invalid("edge '", info.DisplayName(),
                                    "': only parquet adj_lists are supported, got '",
                                    adj.file_type, "'");
    }
    if (adj.IsOrderedBySource()) has_ordered_by_source = true;
  }
  if (!has_ordered_by_source) {
    return arrow::Status::Invalid("edge '", info.DisplayName(),
                                  "' must have an ordered_by_source adj_list "
                                  "(linkgar v0.1 limitation)");
  }
  ARROW_RETURN_NOT_OK(ValidatePropertyGroups(
      info.property_groups, "edge '" + info.DisplayName() + "'"));
  if (info.FindProperty("src") != nullptr || info.FindProperty("dst") != nullptr) {
    // "src" and "dst" are reserved input columns of the logical edge table.
    // Storing them as user properties is ambiguous in the writer API.
    return arrow::Status::Invalid(
        "edge '", info.DisplayName(),
        "': property names 'src' and 'dst' are reserved for endpoints");
  }
  const EdgeExtra& extra = info.x_linkgar;
  if (extra.edge_primary) {
    if (extra.primary_key.empty()) {
      return arrow::Status::Invalid("edge '", info.DisplayName(),
                                    "': edge_primary requires primary_key");
    }
    const Property* pk = info.FindProperty(extra.primary_key);
    if (pk == nullptr) {
      return arrow::Status::Invalid("edge '", info.DisplayName(),
                                    "': primary_key '", extra.primary_key,
                                    "' is not a declared edge property");
    }
    if (pk->data_type != "int64") {
      return arrow::Status::Invalid("edge '", info.DisplayName(),
                                    "': primary_key '", extra.primary_key,
                                    "' must have data_type int64");
    }
    const EdgeIndexSpec& index = extra.index;
    if (!index.mode.empty()) {
      if (index.mode != "identity" && index.mode != "dense" && index.mode != "sorted") {
        return arrow::Status::Invalid("edge '", info.DisplayName(),
                                      "': index.mode must be identity|dense|sorted, got '",
                                      index.mode, "'");
      }
      if (index.count < 0) {
        return arrow::Status::Invalid("edge '", info.DisplayName(),
                                      "': index.count must be >= 0");
      }
      if (index.file_type != "arrow") {
        return arrow::Status::Invalid("edge '", info.DisplayName(),
                                      "': index.file_type must be 'arrow'");
      }
      if (index.mode != "identity" && index.path.empty()) {
        return arrow::Status::Invalid("edge '", info.DisplayName(),
                                      "': index.mode '", index.mode, "' requires index.path");
      }
    }
  } else if (!extra.index.mode.empty()) {
    return arrow::Status::Invalid("edge '", info.DisplayName(),
                                  "': index is declared but edge_primary is false");
  }
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// GraphInfo
// ---------------------------------------------------------------------------
arrow::Result<GraphInfo> ParseGraphInfoYaml(const std::string& text) {
  ARROW_ASSIGN_OR_RAISE(YamlNode root, ParseYaml(text));
  const std::string ctx = "graph info";
  if (!root.IsMap()) return arrow::Status::Invalid(ctx, ": expected a top-level mapping");
  GraphInfo info;
  ARROW_ASSIGN_OR_RAISE(info.name, NodeString(root, "name", ctx, true));
  ARROW_ASSIGN_OR_RAISE(info.prefix, NodeString(root, "prefix", ctx, false, "./"));
  ARROW_ASSIGN_OR_RAISE(info.version, NodeString(root, "version", ctx, false, "gar/v1"));

  const YamlNode& vertices = root["vertices"];
  if (!vertices.IsSeq()) {
    return arrow::Status::Invalid(ctx, ": 'vertices' must be a sequence");
  }
  for (const auto& v : vertices.seq_items()) {
    if (!v.IsScalar()) {
      return arrow::Status::Invalid(ctx, ": 'vertices' entries must be file names");
    }
    info.vertex_files.push_back(v.AsString());
  }
  const YamlNode& edges = root["edges"];
  if (!edges.IsNull()) {
    if (!edges.IsSeq()) {
      return arrow::Status::Invalid(ctx, ": 'edges' must be a sequence");
    }
    for (const auto& e : edges.seq_items()) {
      if (!e.IsScalar()) {
        return arrow::Status::Invalid(ctx, ": 'edges' entries must be file names");
      }
      info.edge_files.push_back(e.AsString());
    }
  }
  ARROW_ASSIGN_OR_RAISE(info.x_linkgar, ParseGraphExtra(root["x_linkgar"], ctx));
  return info;
}

std::string DumpGraphInfoYaml(const GraphInfo& info) {
  YamlNode root = YamlNode::Map();
  root.Set("name", YamlNode::Scalar(info.name));
  root.Set("prefix", YamlNode::Scalar(info.prefix));
  YamlNode vertices = YamlNode::Seq();
  for (const auto& f : info.vertex_files) vertices.Push(YamlNode::Scalar(f));
  root.Set("vertices", std::move(vertices));
  YamlNode edges = YamlNode::Seq();
  for (const auto& f : info.edge_files) edges.Push(YamlNode::Scalar(f));
  root.Set("edges", std::move(edges));
  root.Set("version", YamlNode::Scalar(info.version));
  if (!info.x_linkgar.version.empty() || !info.x_linkgar.arrow_cache_root.empty()) {
    root.Set("x_linkgar", DumpGraphExtra(info.x_linkgar));
  }
  return DumpYaml(root);
}

arrow::Status ValidateGraphInfo(const GraphInfo& info) {
  if (info.name.empty()) return arrow::Status::Invalid("graph name must not be empty");
  if (info.prefix.empty()) return arrow::Status::Invalid("graph prefix must not be empty");
  if (info.vertices.empty()) {
    return arrow::Status::Invalid("graph must declare at least one vertex type");
  }
  std::set<std::string> vertex_types;
  for (const auto& v : info.vertices) {
    ARROW_RETURN_NOT_OK(ValidateVertexInfo(v));
    if (!vertex_types.insert(v.type).second) {
      return arrow::Status::Invalid("duplicate vertex type '", v.type, "'");
    }
  }
  std::set<std::string> edge_keys;
  for (const auto& e : info.edges) {
    ARROW_RETURN_NOT_OK(ValidateEdgeInfo(e));
    if (info.FindVertex(e.src_type) == nullptr) {
      return arrow::Status::Invalid("edge '", e.DisplayName(), "': unknown src vertex type '",
                                    e.src_type, "'");
    }
    if (info.FindVertex(e.dst_type) == nullptr) {
      return arrow::Status::Invalid("edge '", e.DisplayName(), "': unknown dst vertex type '",
                                    e.dst_type, "'");
    }
    const std::string key = e.FileStem();
    if (!edge_keys.insert(key).second) {
      return arrow::Status::Invalid("duplicate edge type '", key, "'");
    }
  }
  return arrow::Status::OK();
}

// ---------------------------------------------------------------------------
// Local filesystem helpers
// ---------------------------------------------------------------------------
std::string ResolveDataDir(const std::string& dataset_dir, const std::string& prefix) {
  if (prefix.empty() || prefix == "." || prefix == "./") return dataset_dir;
  fs::path p(prefix);
  if (p.is_absolute()) return p.lexically_normal().generic_string();
  return (fs::path(dataset_dir) / p).lexically_normal().generic_string();
}

arrow::Status EnsureParentDirectory(const std::string& path) {
  std::error_code ec;
  const fs::path parent = fs::path(path).parent_path();
  if (!parent.empty()) {
    fs::create_directories(parent, ec);
    if (ec) {
      return arrow::Status::IOError("Failed to create directory '", parent.string(),
                                    "': ", ec.message());
    }
  }
  return arrow::Status::OK();
}

arrow::Result<std::string> ReadTextFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return arrow::Status::IOError("Failed to open file for reading: ", path);
  std::ostringstream ss;
  ss << in.rdbuf();
  if (in.bad()) return arrow::Status::IOError("Failed to read file: ", path);
  return ss.str();
}

arrow::Status WriteTextFile(const std::string& path, const std::string& content) {
  ARROW_RETURN_NOT_OK(EnsureParentDirectory(path));
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  if (!out) return arrow::Status::IOError("Failed to open file for writing: ", path);
  out.write(content.data(), static_cast<std::streamsize>(content.size()));
  out.close();
  if (!out) return arrow::Status::IOError("Failed to write file: ", path);
  return arrow::Status::OK();
}

arrow::Result<int64_t> ReadRawInt64File(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return arrow::Status::IOError("Failed to open raw int64 file: ", path);
  int64_t value = 0;
  in.read(reinterpret_cast<char*>(&value), sizeof(value));
  if (in.gcount() != static_cast<std::streamsize>(sizeof(value))) {
    return arrow::Status::IOError("Raw int64 file has invalid size: ", path);
  }
  return value;
}

arrow::Status WriteRawInt64File(const std::string& path, int64_t value) {
  ARROW_RETURN_NOT_OK(EnsureParentDirectory(path));
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  if (!out) return arrow::Status::IOError("Failed to open raw int64 file: ", path);
  out.write(reinterpret_cast<const char*>(&value), sizeof(value));
  out.close();
  if (!out) return arrow::Status::IOError("Failed to write raw int64 file: ", path);
  return arrow::Status::OK();
}

arrow::Result<std::string> FindGraphMetadataFile(const std::string& dataset_dir_or_file) {
  if (!dataset_dir_or_file.empty()) {
    std::string lower = dataset_dir_or_file;
    for (char& c : lower) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    const bool looks_yaml = lower.size() >= 4 &&
                            (lower.rfind(".yml") == lower.size() - 4 ||
                             lower.rfind(".yaml") == lower.size() - 5);
    if (looks_yaml) return dataset_dir_or_file;
  }
  std::error_code ec;
  if (!fs::exists(dataset_dir_or_file, ec) || !fs::is_directory(dataset_dir_or_file, ec)) {
    return arrow::Status::KeyError("Dataset directory not found: ", dataset_dir_or_file);
  }
  std::vector<std::string> candidates;
  for (const auto& entry : fs::directory_iterator(dataset_dir_or_file, ec)) {
    if (ec) {
      return arrow::Status::IOError("Failed to list dataset directory '",
                                    dataset_dir_or_file, "': ", ec.message());
    }
    if (!entry.is_regular_file()) continue;
    const std::string name = entry.path().filename().string();
    if (name.size() > 10 && name.rfind(".graph.yml") == name.size() - 10) {
      candidates.push_back(entry.path().string());
    }
  }
  if (candidates.empty()) {
    return arrow::Status::KeyError("No *.graph.yml found in ", dataset_dir_or_file);
  }
  if (candidates.size() == 1) return candidates[0];
  const std::string expected =
      (fs::path(dataset_dir_or_file) / (fs::path(dataset_dir_or_file).filename().string() +
                                        ".graph.yml"))
          .string();
  for (const auto& candidate : candidates) {
    if (fs::equivalent(candidate, expected, ec)) return candidate;
  }
  // Fall back to lexicographically first but report explicit ambiguity only if
  // the directory basename does not match. Prefer a deterministic choice.
  std::sort(candidates.begin(), candidates.end());
  return candidates[0];
}

arrow::Result<GraphInfo> LoadGraphInfo(const std::string& dataset_dir_or_file) {
  ARROW_ASSIGN_OR_RAISE(const std::string graph_file,
                        FindGraphMetadataFile(dataset_dir_or_file));
  const fs::path dataset_dir = fs::path(graph_file).parent_path();
  ARROW_ASSIGN_OR_RAISE(const std::string graph_text, ReadTextFile(graph_file));
  ARROW_ASSIGN_OR_RAISE(GraphInfo info, ParseGraphInfoYaml(graph_text));

  for (const auto& file : info.vertex_files) {
    const std::string path = JoinPath(dataset_dir.string(), file);
    ARROW_ASSIGN_OR_RAISE(const std::string text, ReadTextFile(path));
    ARROW_ASSIGN_OR_RAISE(VertexInfo vertex, ParseVertexInfoYaml(text));
    info.vertices.push_back(std::move(vertex));
  }
  for (const auto& file : info.edge_files) {
    const std::string path = JoinPath(dataset_dir.string(), file);
    ARROW_ASSIGN_OR_RAISE(const std::string text, ReadTextFile(path));
    ARROW_ASSIGN_OR_RAISE(EdgeInfo edge, ParseEdgeInfoYaml(text));
    info.edges.push_back(std::move(edge));
  }
  ARROW_RETURN_NOT_OK(ValidateGraphInfo(info));
  return info;
}

arrow::Status SaveGraphMetadata(const std::string& dataset_dir, const GraphInfo& info) {
  GraphInfo out = info;
  ARROW_RETURN_NOT_OK(ValidateGraphInfo(out));
  if (out.vertex_files.size() != out.vertices.size()) {
    out.vertex_files.clear();
  }
  if (out.vertex_files.empty()) {
    for (const auto& v : out.vertices) {
      out.vertex_files.push_back(v.type + ".vertex.yml");
    }
  }
  if (out.edge_files.size() != out.edges.size()) {
    out.edge_files.clear();
  }
  if (out.edge_files.empty()) {
    for (const auto& e : out.edges) {
      out.edge_files.push_back(e.FileStem() + ".edge.yml");
    }
  }
  for (size_t i = 0; i < out.vertices.size(); ++i) {
    ARROW_RETURN_NOT_OK(WriteTextFile(JoinPath(dataset_dir, out.vertex_files[i]),
                                      DumpVertexInfoYaml(out.vertices[i])));
  }
  for (size_t i = 0; i < out.edges.size(); ++i) {
    ARROW_RETURN_NOT_OK(WriteTextFile(JoinPath(dataset_dir, out.edge_files[i]),
                                      DumpEdgeInfoYaml(out.edges[i])));
  }
  return WriteTextFile(JoinPath(dataset_dir, out.name + ".graph.yml"),
                       DumpGraphInfoYaml(out));
}

}  // namespace linkgar
