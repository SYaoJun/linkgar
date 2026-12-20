#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <arrow/array.h>
#include <arrow/table.h>

namespace linkgar {

// Convenience helpers for building Arrow arrays / tables when producing edge
// tables for GraphWriter. They are intentionally small and non-owning: the
// returned arrays are backed by freshly allocated Arrow buffers.
std::shared_ptr<arrow::Array> Int64ArrayFromVector(const std::vector<int64_t>& values);
std::shared_ptr<arrow::Array> Int32ArrayFromVector(const std::vector<int32_t>& values);
std::shared_ptr<arrow::Array> FloatArrayFromVector(const std::vector<float>& values);
std::shared_ptr<arrow::Array> DoubleArrayFromVector(const std::vector<double>& values);
std::shared_ptr<arrow::Array> BoolArrayFromVector(const std::vector<uint8_t>& values);
std::shared_ptr<arrow::Array> StringArrayFromVector(const std::vector<std::string>& values);

std::shared_ptr<arrow::Array> Int64ListArrayFromVectors(
    const std::vector<std::vector<int64_t>>& rows);
std::shared_ptr<arrow::Array> FloatListArrayFromVectors(
    const std::vector<std::vector<float>>& rows);
std::shared_ptr<arrow::Array> StringListArrayFromVectors(
    const std::vector<std::vector<std::string>>& rows);

std::shared_ptr<arrow::Table> MakeTable(
    const std::vector<std::string>& names,
    const std::vector<std::shared_ptr<arrow::Array>>& arrays);

}  // namespace linkgar
