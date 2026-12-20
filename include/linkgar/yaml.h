#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <arrow/result.h>
#include <arrow/status.h>

namespace linkgar {

// A tiny YAML DOM covering the subset used by GraphAr / linkgar metadata files:
// block mappings, block sequences, scalars (plain, single- and double-quoted).
class YamlNode {
 public:
  enum class Kind { kNull, kScalar, kMap, kSeq };

  YamlNode() = default;

  static YamlNode Null() { return YamlNode(); }
  static YamlNode Scalar(std::string value);
  // A scalar that is already valid plain YAML (numbers, true/false); dumped
  // without quotes.
  static YamlNode Plain(std::string value);
  static YamlNode Map();
  static YamlNode Seq();

  Kind kind() const { return kind_; }
  bool IsNull() const { return kind_ == Kind::kNull; }
  bool IsScalar() const { return kind_ == Kind::kScalar; }
  bool IsMap() const { return kind_ == Kind::kMap; }
  bool IsSeq() const { return kind_ == Kind::kSeq; }
  bool IsPlain() const { return plain_; }

  bool Has(const std::string& key) const;
  // Returns a shared null node when the key is absent.
  const YamlNode& Get(const std::string& key) const;
  const YamlNode& operator[](const std::string& key) const { return Get(key); }

  const std::vector<std::pair<std::string, YamlNode>>& map_items() const;
  const std::vector<YamlNode>& seq_items() const;
  const std::string& scalar() const;

  void Set(const std::string& key, YamlNode value);
  void Push(YamlNode value);

  // Scalar conversions. They return defaults / throw std::runtime_error on
  // malformed input; metadata loaders validate kinds before calling.
  std::string AsString() const;
  int64_t AsInt64() const;
  bool AsBool() const;
  double AsDouble() const;

 private:
  Kind kind_ = Kind::kNull;
  bool plain_ = false;
  std::string scalar_;
  std::vector<std::pair<std::string, YamlNode>> map_;
  std::vector<YamlNode> seq_;
};

arrow::Result<YamlNode> ParseYaml(const std::string& text);
std::string DumpYaml(const YamlNode& root);

}  // namespace linkgar
