#pragma once

#include <memory>
#include <string>

#include <arrow/result.h>
#include <arrow/type.h>

namespace linkgar {

// GraphAr property type names supported by linkgar:
//   bool, int32, int64, float, double, string, date, timestamp,
//   list<bool|int32|int64|float|double|string>
arrow::Result<std::shared_ptr<arrow::DataType>> DataTypeFromName(const std::string& name);
arrow::Result<std::string> DataTypeName(const std::shared_ptr<arrow::DataType>& type);
arrow::Status ValidateDataTypeName(const std::string& name);

}  // namespace linkgar
