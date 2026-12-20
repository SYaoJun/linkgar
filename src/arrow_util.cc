#include "linkgar/arrow_util.h"

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_nested.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/buffer.h>
#include <arrow/status.h>
#include <arrow/util/logging.h>

namespace linkgar {

namespace {

template <typename Builder, typename Fill>
std::shared_ptr<arrow::Array> BuildArray(Fill&& fill) {
  Builder builder;
  fill(&builder);
  std::shared_ptr<arrow::Array> out;
  ARROW_CHECK_OK(builder.Finish(&out));
  return out;
}

template <typename T>
std::shared_ptr<arrow::Array> PrimitiveArrayFromVector(const std::vector<T>& values) {
  using Builder = arrow::CTypeTraits<T>::BuilderType;
  return BuildArray<Builder>([&](Builder* builder) {
    ARROW_CHECK_OK(builder->Reserve(static_cast<int64_t>(values.size())));
    for (const auto& v : values) ARROW_CHECK_OK(builder->Append(v));
  });
}

template <typename T, typename BuilderT>
std::shared_ptr<arrow::Array> ListArrayFromVectors(
    const std::vector<std::vector<T>>& rows) {
  auto value_builder = std::make_shared<BuilderT>();
  arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
  for (const auto& row : rows) {
    ARROW_CHECK_OK(builder.Append(true));
    for (const auto& v : row) ARROW_CHECK_OK(value_builder->Append(v));
  }
  std::shared_ptr<arrow::Array> out;
  ARROW_CHECK_OK(builder.Finish(&out));
  return out;
}

}  // namespace

std::shared_ptr<arrow::Array> Int64ArrayFromVector(const std::vector<int64_t>& values) {
  return PrimitiveArrayFromVector(values);
}

std::shared_ptr<arrow::Array> Int32ArrayFromVector(const std::vector<int32_t>& values) {
  return PrimitiveArrayFromVector(values);
}

std::shared_ptr<arrow::Array> FloatArrayFromVector(const std::vector<float>& values) {
  return PrimitiveArrayFromVector(values);
}

std::shared_ptr<arrow::Array> DoubleArrayFromVector(const std::vector<double>& values) {
  return PrimitiveArrayFromVector(values);
}

std::shared_ptr<arrow::Array> BoolArrayFromVector(const std::vector<uint8_t>& values) {
  return BuildArray<arrow::BooleanBuilder>([&](arrow::BooleanBuilder* builder) {
    ARROW_CHECK_OK(builder->Reserve(static_cast<int64_t>(values.size())));
    for (uint8_t v : values) ARROW_CHECK_OK(builder->Append(v != 0));
  });
}

std::shared_ptr<arrow::Array> StringArrayFromVector(
    const std::vector<std::string>& values) {
  return BuildArray<arrow::StringBuilder>([&](arrow::StringBuilder* builder) {
    ARROW_CHECK_OK(builder->Reserve(static_cast<int64_t>(values.size())));
    for (const auto& v : values) ARROW_CHECK_OK(builder->Append(v));
  });
}

std::shared_ptr<arrow::Array> Int64ListArrayFromVectors(
    const std::vector<std::vector<int64_t>>& rows) {
  return ListArrayFromVectors<int64_t, arrow::Int64Builder>(rows);
}

std::shared_ptr<arrow::Array> FloatListArrayFromVectors(
    const std::vector<std::vector<float>>& rows) {
  return ListArrayFromVectors<float, arrow::FloatBuilder>(rows);
}

std::shared_ptr<arrow::Array> StringListArrayFromVectors(
    const std::vector<std::vector<std::string>>& rows) {
  return ListArrayFromVectors<std::string, arrow::StringBuilder>(rows);
}

std::shared_ptr<arrow::Table> MakeTable(
    const std::vector<std::string>& names,
    const std::vector<std::shared_ptr<arrow::Array>>& arrays) {
  ARROW_CHECK_EQ(names.size(), arrays.size());
  arrow::FieldVector fields;
  fields.reserve(names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    fields.push_back(arrow::field(names[i], arrays[i]->type()));
  }
  return arrow::Table::Make(std::make_shared<arrow::Schema>(std::move(fields)), arrays);
}

}  // namespace linkgar
