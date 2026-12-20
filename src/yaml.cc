#include "linkgar/yaml.h"

#include <cctype>
#include <charconv>
#include <cstdlib>
#include <sstream>
#include <stdexcept>

namespace linkgar {

namespace {

const YamlNode& NullNode() {
  static const YamlNode kNull;
  return kNull;
}

std::string Trim(const std::string& s) {
  size_t begin = 0, end = s.size();
  while (begin < end && std::isspace(static_cast<unsigned char>(s[begin]))) ++begin;
  while (end > begin && std::isspace(static_cast<unsigned char>(s[end - 1]))) --end;
  return s.substr(begin, end - begin);
}

bool IsSeqItem(const std::string& content) {
  return content == "-" || (content.size() >= 2 && content[0] == '-' && content[1] == ' ');
}

std::string StripInlineComment(const std::string& s) {
  bool in_single = false;
  bool in_double = false;
  for (size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    if (in_double) {
      if (c == '\\' && i + 1 < s.size()) {
        ++i;
      } else if (c == '"') {
        in_double = false;
      }
      continue;
    }
    if (in_single) {
      if (c == '\'') {
        if (i + 1 < s.size() && s[i + 1] == '\'') {
          ++i;
        } else {
          in_single = false;
        }
      }
      continue;
    }
    if (c == '"') {
      in_double = true;
    } else if (c == '\'') {
      in_single = true;
    } else if (c == '#' && (i == 0 || std::isspace(static_cast<unsigned char>(s[i - 1])))) {
      return Trim(s.substr(0, i));
    }
  }
  return s;
}

bool SplitMapEntry(const std::string& content, std::string* key, std::string* value) {
  bool in_single = false;
  bool in_double = false;
  for (size_t i = 0; i < content.size(); ++i) {
    const char c = content[i];
    if (in_double) {
      if (c == '\\' && i + 1 < content.size()) {
        ++i;
      } else if (c == '"') {
        in_double = false;
      }
      continue;
    }
    if (in_single) {
      if (c == '\'') {
        if (i + 1 < content.size() && content[i + 1] == '\'') {
          ++i;
        } else {
          in_single = false;
        }
      }
      continue;
    }
    if (c == '"') {
      in_double = true;
      continue;
    }
    if (c == '\'') {
      in_single = true;
      continue;
    }
    if (c == ':' && (i + 1 == content.size() || content[i + 1] == ' ' || content[i + 1] == '\t')) {
      *key = Trim(content.substr(0, i));
      *value = Trim(content.substr(i + 1));
      return !key->empty();
    }
  }
  return false;
}

std::string ParseScalarText(const std::string& raw) {
  std::string s = Trim(raw);
  if (s.size() >= 2 && s.front() == '"' && s.back() == '"') {
    std::string out;
    out.reserve(s.size() - 2);
    for (size_t i = 1; i + 1 < s.size(); ++i) {
      char c = s[i];
      if (c == '\\' && i + 2 < s.size()) {
        char next = s[++i];
        switch (next) {
          case 'n':
            out.push_back('\n');
            break;
          case 't':
            out.push_back('\t');
            break;
          case 'r':
            out.push_back('\r');
            break;
          case '"':
            out.push_back('"');
            break;
          case '\\':
            out.push_back('\\');
            break;
          default:
            out.push_back(next);
            break;
        }
      } else {
        out.push_back(c);
      }
    }
    return out;
  }
  if (s.size() >= 2 && s.front() == '\'' && s.back() == '\'') {
    std::string out;
    out.reserve(s.size() - 2);
    for (size_t i = 1; i + 1 < s.size(); ++i) {
      if (s[i] == '\'' && i + 2 < s.size() && s[i + 1] == '\'') {
        out.push_back('\'');
        ++i;
      } else {
        out.push_back(s[i]);
      }
    }
    return out;
  }
  return s;
}

struct Line {
  int indent = 0;
  std::string content;
  int line_no = 0;
};

class Parser {
 public:
  explicit Parser(std::vector<Line> lines) : lines_(std::move(lines)) {}

  arrow::Result<YamlNode> Parse() {
    if (lines_.empty()) {
      return YamlNode::Map();
    }
    ARROW_ASSIGN_OR_RAISE(auto node, ParseBlock(lines_[0].indent));
    if (pos_ < lines_.size()) {
      return arrow::Status::Invalid("Unexpected YAML content at line ", lines_[pos_].line_no,
                                    ": ", lines_[pos_].content);
    }
    return node;
  }

 private:
  arrow::Result<YamlNode> ParseBlock(int indent) {
    if (pos_ >= lines_.size() || lines_[pos_].indent < indent) {
      return YamlNode::Null();
    }
    if (IsSeqItem(lines_[pos_].content)) {
      return ParseSeq(lines_[pos_].indent);
    }
    return ParseMap(lines_[pos_].indent);
  }

  arrow::Status ParseMapEntryInto(YamlNode* node, const std::string& key,
                                  const std::string& value, int map_indent) {
    if (value.empty()) {
      if (pos_ < lines_.size()) {
        const Line& next = lines_[pos_];
        if (next.indent > map_indent) {
          ARROW_ASSIGN_OR_RAISE(auto child, ParseBlock(next.indent));
          node->Set(key, std::move(child));
          return arrow::Status::OK();
        }
        if (next.indent == map_indent && IsSeqItem(next.content)) {
          ARROW_ASSIGN_OR_RAISE(auto child, ParseSeq(map_indent));
          node->Set(key, std::move(child));
          return arrow::Status::OK();
        }
      }
      node->Set(key, YamlNode::Null());
      return arrow::Status::OK();
    }
    if (value == "[]") {
      node->Set(key, YamlNode::Seq());
    } else if (value == "{}") {
      node->Set(key, YamlNode::Map());
    } else {
      node->Set(key, YamlNode::Scalar(ParseScalarText(value)));
    }
    return arrow::Status::OK();
  }

  arrow::Result<YamlNode> ParseMap(int indent) {
    YamlNode node = YamlNode::Map();
    while (pos_ < lines_.size()) {
      const Line& line = lines_[pos_];
      if (line.indent < indent) {
        break;
      }
      if (line.indent > indent) {
        return arrow::Status::Invalid("Unexpected indentation at line ", line.line_no, ": ",
                                      line.content);
      }
      if (IsSeqItem(line.content)) {
        break;
      }
      std::string key, value;
      if (!SplitMapEntry(line.content, &key, &value)) {
        return arrow::Status::Invalid("Invalid YAML mapping at line ", line.line_no, ": ",
                                      line.content);
      }
      ++pos_;
      ARROW_RETURN_NOT_OK(ParseMapEntryInto(&node, key, value, indent));
    }
    return node;
  }

  arrow::Result<YamlNode> ParseSeq(int indent) {
    YamlNode node = YamlNode::Seq();
    while (pos_ < lines_.size()) {
      const Line& line = lines_[pos_];
      if (line.indent < indent) {
        break;
      }
      if (line.indent > indent) {
        return arrow::Status::Invalid("Unexpected indentation at line ", line.line_no, ": ",
                                      line.content);
      }
      if (!IsSeqItem(line.content)) {
        break;
      }
      int rest_offset = 1;
      while (rest_offset < static_cast<int>(line.content.size()) &&
             line.content[rest_offset] == ' ') {
        ++rest_offset;
      }
      std::string rest = Trim(line.content.substr(rest_offset));
      ++pos_;
      if (rest.empty()) {
        if (pos_ < lines_.size() && lines_[pos_].indent > indent) {
          ARROW_ASSIGN_OR_RAISE(auto child, ParseBlock(lines_[pos_].indent));
          node.Push(std::move(child));
        } else {
          node.Push(YamlNode::Null());
        }
        continue;
      }
      std::string key, value;
      if (SplitMapEntry(rest, &key, &value)) {
        const int map_indent = indent + rest_offset;
        YamlNode map_node = YamlNode::Map();
        ARROW_RETURN_NOT_OK(ParseMapEntryInto(&map_node, key, value, map_indent));
        while (pos_ < lines_.size()) {
          const Line& next = lines_[pos_];
          if (next.indent < map_indent) {
            break;
          }
          if (next.indent > map_indent) {
            return arrow::Status::Invalid("Unexpected indentation at line ", next.line_no, ": ",
                                          next.content);
          }
          if (IsSeqItem(next.content)) {
            // Nested sequence at the same indent as the parent key, e.g.
            // - items:
            //   - foo
            // is not the continuation of this mapping; treat it as an error
            // unless a previous key explicitly asked for it (handled above).
            return arrow::Status::Invalid("Unexpected sequence item at line ", next.line_no,
                                          ": ", next.content);
          }
          std::string k, v;
          if (!SplitMapEntry(next.content, &k, &v)) {
            return arrow::Status::Invalid("Invalid YAML mapping at line ", next.line_no, ": ",
                                          next.content);
          }
          ++pos_;
          ARROW_RETURN_NOT_OK(ParseMapEntryInto(&map_node, k, v, map_indent));
        }
        node.Push(std::move(map_node));
      } else if (rest == "[]") {
        node.Push(YamlNode::Seq());
      } else if (rest == "{}") {
        node.Push(YamlNode::Map());
      } else {
        node.Push(YamlNode::Scalar(ParseScalarText(rest)));
      }
    }
    return node;
  }

  std::vector<Line> lines_;
  size_t pos_ = 0;
};

bool LooksLikeNumber(const std::string& s) {
  if (s.empty()) return false;
  size_t i = 0;
  if (s[i] == '+' || s[i] == '-') ++i;
  if (i >= s.size()) return false;
  bool digits = false;
  bool dot = false;
  bool exp = false;
  for (; i < s.size(); ++i) {
    char c = s[i];
    if (std::isdigit(static_cast<unsigned char>(c))) {
      digits = true;
    } else if (c == '.' && !dot && !exp) {
      dot = true;
    } else if ((c == 'e' || c == 'E') && digits && !exp) {
      exp = true;
      if (i + 1 < s.size() && (s[i + 1] == '+' || s[i + 1] == '-')) ++i;
    } else {
      return false;
    }
  }
  return digits;
}

std::string QuoteScalar(const std::string& s) {
  bool need_quote = s.empty();
  if (!need_quote) {
    const std::string lowered = [&] {
      std::string t = s;
      for (char& c : t) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
      return t;
    }();
    if (lowered == "true" || lowered == "false" || lowered == "null" || lowered == "~" ||
        lowered == "yes" || lowered == "no") {
      need_quote = true;
    }
  }
  if (!need_quote && LooksLikeNumber(s)) need_quote = true;
  if (!need_quote) {
    if (s.front() == ' ' || s.back() == ' ') need_quote = true;
    const std::string special_first = "-?:,[]{}#&*!|>'\"%@`";
    if (special_first.find(s.front()) != std::string::npos) need_quote = true;
  }
  if (!need_quote) {
    for (char c : s) {
      if (c == '\n' || c == '\r' || c == '\t' || c == '"' || c == '#' || c == ':') {
        need_quote = true;
        break;
      }
    }
  }
  if (!need_quote) return s;
  std::string out = "\"";
  for (char c : s) {
    switch (c) {
      case '\\':
        out += "\\\\";
        break;
      case '"':
        out += "\\\"";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        out.push_back(c);
        break;
    }
  }
  out.push_back('"');
  return out;
}

void DumpMap(const YamlNode& node, int indent, std::string* out);
void DumpSeq(const YamlNode& node, int indent, std::string* out);

std::string FormatScalar(const YamlNode& node) {
  return node.IsPlain() ? node.scalar() : QuoteScalar(node.scalar());
}

void DumpValueAfterKey(const YamlNode& value, int key_indent, std::string* out) {
  if (value.IsNull()) {
    *out += " null\n";
  } else if (value.IsScalar()) {
    *out += " " + FormatScalar(value) + "\n";
  } else if (value.IsMap()) {
    if (value.map_items().empty()) {
      *out += " {}\n";
    } else {
      *out += "\n";
      DumpMap(value, key_indent + 2, out);
    }
  } else {
    if (value.seq_items().empty()) {
      *out += " []\n";
    } else {
      *out += "\n";
      DumpSeq(value, key_indent + 2, out);
    }
  }
}

void DumpSeq(const YamlNode& node, int indent, std::string* out) {
  const std::string pad(static_cast<size_t>(indent), ' ');
  for (const auto& item : node.seq_items()) {
    if (item.IsNull()) {
      *out += pad + "- null\n";
    } else if (item.IsScalar()) {
      *out += pad + "- " + FormatScalar(item) + "\n";
    } else if (item.IsSeq()) {
      if (item.seq_items().empty()) {
        *out += pad + "- []\n";
      } else {
        *out += pad + "-\n";
        DumpSeq(item, indent + 2, out);
      }
    } else {
      const auto& items = item.map_items();
      if (items.empty()) {
        *out += pad + "- {}\n";
      } else {
        *out += pad + "- " + items[0].first + ":";
        DumpValueAfterKey(items[0].second, indent + 2, out);
        for (size_t i = 1; i < items.size(); ++i) {
          *out += pad + "  " + items[i].first + ":";
          DumpValueAfterKey(items[i].second, indent + 2, out);
        }
      }
    }
  }
}

void DumpMap(const YamlNode& node, int indent, std::string* out) {
  const std::string pad(static_cast<size_t>(indent), ' ');
  for (const auto& [key, value] : node.map_items()) {
    *out += pad + key + ":";
    DumpValueAfterKey(value, indent, out);
  }
}

}  // namespace

YamlNode YamlNode::Scalar(std::string value) {
  YamlNode node;
  node.kind_ = Kind::kScalar;
  node.scalar_ = std::move(value);
  return node;
}

YamlNode YamlNode::Plain(std::string value) {
  YamlNode node;
  node.kind_ = Kind::kScalar;
  node.plain_ = true;
  node.scalar_ = std::move(value);
  return node;
}

YamlNode YamlNode::Map() {
  YamlNode node;
  node.kind_ = Kind::kMap;
  return node;
}

YamlNode YamlNode::Seq() {
  YamlNode node;
  node.kind_ = Kind::kSeq;
  return node;
}

bool YamlNode::Has(const std::string& key) const {
  if (kind_ != Kind::kMap) return false;
  for (const auto& kv : map_) {
    if (kv.first == key) return true;
  }
  return false;
}

const YamlNode& YamlNode::Get(const std::string& key) const {
  if (kind_ == Kind::kMap) {
    for (const auto& kv : map_) {
      if (kv.first == key) return kv.second;
    }
  }
  return NullNode();
}

const std::vector<std::pair<std::string, YamlNode>>& YamlNode::map_items() const {
  static const std::vector<std::pair<std::string, YamlNode>> kEmpty;
  return kind_ == Kind::kMap ? map_ : kEmpty;
}

const std::vector<YamlNode>& YamlNode::seq_items() const {
  static const std::vector<YamlNode> kEmpty;
  return kind_ == Kind::kSeq ? seq_ : kEmpty;
}

const std::string& YamlNode::scalar() const {
  static const std::string kEmpty;
  return kind_ == Kind::kScalar ? scalar_ : kEmpty;
}

void YamlNode::Set(const std::string& key, YamlNode value) {
  if (kind_ != Kind::kMap) {
    kind_ = Kind::kMap;
    map_.clear();
  }
  for (auto& kv : map_) {
    if (kv.first == key) {
      kv.second = std::move(value);
      return;
    }
  }
  map_.emplace_back(key, std::move(value));
}

void YamlNode::Push(YamlNode value) {
  if (kind_ != Kind::kSeq) {
    kind_ = Kind::kSeq;
    seq_.clear();
  }
  seq_.push_back(std::move(value));
}

std::string YamlNode::AsString() const {
  if (kind_ != Kind::kScalar) {
    throw std::runtime_error("YAML node is not a scalar");
  }
  return scalar_;
}

int64_t YamlNode::AsInt64() const {
  const std::string s = AsString();
  int64_t value = 0;
  const auto* begin = s.data();
  const auto* end = s.data() + s.size();
  auto result = std::from_chars(begin, end, value);
  if (result.ec != std::errc() || result.ptr != end) {
    throw std::runtime_error("YAML scalar is not an int64: " + s);
  }
  return value;
}

bool YamlNode::AsBool() const {
  const std::string s = AsString();
  if (s == "true" || s == "True" || s == "TRUE") return true;
  if (s == "false" || s == "False" || s == "FALSE") return false;
  throw std::runtime_error("YAML scalar is not a boolean: " + s);
}

double YamlNode::AsDouble() const {
  const std::string s = AsString();
  char* end = nullptr;
  double value = std::strtod(s.c_str(), &end);
  if (end == s.c_str() || *end != '\0') {
    throw std::runtime_error("YAML scalar is not a double: " + s);
  }
  return value;
}

arrow::Result<YamlNode> ParseYaml(const std::string& text) {
  std::vector<Line> lines;
  std::istringstream stream(text);
  std::string raw;
  int line_no = 0;
  while (std::getline(stream, raw)) {
    ++line_no;
    if (!raw.empty() && raw.back() == '\r') raw.pop_back();
    int indent = 0;
    while (indent < static_cast<int>(raw.size()) && raw[indent] == ' ') ++indent;
    if (indent < static_cast<int>(raw.size()) && raw[indent] == '\t') {
      return arrow::Status::Invalid("Tab indentation is not supported (line ", line_no, ")");
    }
    std::string content = Trim(raw.substr(static_cast<size_t>(indent)));
    if (content.empty() || content[0] == '#') continue;
    if (content == "---" || content == "...") continue;
    content = StripInlineComment(content);
    if (content.empty()) continue;
    lines.push_back(Line{indent, content, line_no});
  }
  Parser parser(std::move(lines));
  return parser.Parse();
}

std::string DumpYaml(const YamlNode& root) {
  std::string out;
  if (root.IsMap()) {
    DumpMap(root, 0, &out);
  } else if (root.IsSeq()) {
    DumpSeq(root, 0, &out);
  } else if (root.IsScalar()) {
    out = FormatScalar(root) + "\n";
  } else {
    out = "null\n";
  }
  return out;
}

}  // namespace linkgar
