#include "linkgar/types.h"

#include <arrow/type.h>

namespace linkgar {

namespace {

constexpr const char* kListPrefix = "list<";
constexpr size_t kListPrefixLen = 5;

}  // namespace

arrow::Result<std::shared_ptr<arrow::DataType>> DataTypeFromName(const std::string& name) {
  if (name == "bool") return arrow::boolean();
  if (name == "int32") return arrow::int32();
  if (name == "int64") return arrow::int64();
  if (name == "float") return arrow::float32();
  if (name == "double") return arrow::float64();
  if (name == "string") return arrow::utf8();
  if (name == "date") return arrow::date32();
  if (name == "timestamp") return arrow::timestamp(arrow::TimeUnit::MILLI);
  if (name.rfind(kListPrefix, 0) == 0 && name.back() == '>' &&
      name.size() > kListPrefixLen + 1) {
    const std::string child_name =
        name.substr(kListPrefixLen, name.size() - kListPrefixLen - 1);
    ARROW_ASSIGN_OR_RAISE(auto child, DataTypeFromName(child_name));
    if (child->id() == arrow::Type::LIST || child->id() == arrow::Type::DATE32 ||
        child->id() == arrow::Type::TIMESTAMP) {
      return arrow::Status::Invalid("Unsupported list element type in '", name, "'");
    }
    return arrow::list(child);
  }
  return arrow::Status::Invalid("Unsupported property data type: '", name, "'");
}

arrow::Result<std::string> DataTypeName(const std::shared_ptr<arrow::DataType>& type) {
  if (type == nullptr) {
    return arrow::Status::Invalid("Null data type");
  }
  switch (type->id()) {
    case arrow::Type::BOOL:
      return std::string("bool");
    case arrow::Type::INT32:
      return std::string("int32");
    case arrow::Type::INT64:
      return std::string("int64");
    case arrow::Type::FLOAT:
      return std::string("float");
    case arrow::Type::DOUBLE:
      return std::string("double");
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
      return std::string("string");
    case arrow::Type::DATE32:
      return std::string("date");
    case arrow::Type::TIMESTAMP:
      return std::string("timestamp");
    case arrow::Type::LIST: {
      const auto& list_type = static_cast<const arrow::ListType&>(*type);
      ARROW_ASSIGN_OR_RAISE(auto child, DataTypeName(list_type.value_type()));
      return "list<" + child + ">";
    }
    default:
      return arrow::Status::Invalid("Arrow data type '", type->ToString(),
                                    "' has no GraphAr/linkgar type name");
  }
}

arrow::Status ValidateDataTypeName(const std::string& name) {
  return DataTypeFromName(name).status();
}

}  // namespace linkgar
