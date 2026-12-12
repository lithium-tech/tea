#include "tea/table/bridge.h"

#include <string_view>

#include "absl/cleanup/cleanup.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/status.h"
#include "gtest/gtest.h"

extern "C" {
#include "postgres.h"  // NOLINT build/include_subdir

#include "catalog/pg_type.h"
#include "mb/pg_wchar.h"

void SetConstructMdArrayHook(void (*hook)(const Datum*, const bool*, int, const int*, Oid));
}

#ifdef USE_ASSERT_CHECKING
bool assert_enabled = true;

void ExceptionalCondition(const char* conditionName, const char* errorType, const char* fileName, int lineNumber) {
  std::cerr << "conditionName = " << conditionName << '\n'
            << "errorType = " << errorType << '\n'
            << "fileName = " << fileName << '\n'
            << "lineNumber = " << lineNumber << '\n';
  abort();
}
#endif

namespace tea {
namespace {

std::string_view StringViewFromText(text* str) { return {VARDATA(str), VARSIZE_ANY_EXHDR(str)}; }

static_assert(JSONOID == 114, "ArrowToGpConverter assumes jsonoid == 114");

TEST(BridgeTest, MatchLargeArrowTypes) {
  EXPECT_TRUE(MatchArrowColumn(arrow::large_utf8(), TEXTOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::large_utf8(), JSONOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::large_binary(), BYTEAOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::large_binary(), JSONOID, -1));
  EXPECT_FALSE(MatchArrowColumn(arrow::large_binary(), TEXTOID, -1));
  EXPECT_FALSE(MatchArrowColumn(arrow::large_utf8(), BYTEAOID, -1));

  EXPECT_TRUE(MatchArrowColumn(arrow::large_list(arrow::int32()), INT4ARRAYOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::large_list(arrow::large_utf8()), TEXTARRAYOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::large_list(arrow::large_binary()), JSONARRAYOID, -1));
  EXPECT_TRUE(MatchArrowColumn(arrow::list(arrow::large_binary()), BYTEAARRAYOID, -1));
  EXPECT_FALSE(MatchArrowColumn(arrow::large_list(arrow::large_binary()), TEXTARRAYOID, -1));
}

TEST(BridgeTest, ConvertLargeString) {
  arrow::LargeStringBuilder builder;
  ASSERT_TRUE(builder.Append("unused").ok());
  ASSERT_TRUE(builder.Append(R"("\u0413")").ok());
  const auto array = builder.Finish();
  ASSERT_TRUE(array.ok()) << array.status();
  const auto slice = (*array)->Slice(1, 1);
  const auto converter = MakeIdentityConverter();

  auto* text_value = reinterpret_cast<text*>(GetDatumFromArrow(TEXTOID, slice, 0, converter, false));
  absl::Cleanup text_cleanup = [text_value] { pfree(text_value); };
  EXPECT_EQ(StringViewFromText(text_value), R"("\u0413")");

  auto* json_value = reinterpret_cast<text*>(GetDatumFromArrow(JSONOID, slice, 0, converter, true));
  absl::Cleanup json_cleanup = [json_value] { pfree(json_value); };
  EXPECT_EQ(StringViewFromText(json_value), "\"Г\"");
}

TEST(BridgeTest, ConvertLargeBinary) {
  const std::string_view bytes("\0\xff", 2);
  arrow::LargeBinaryBuilder builder;
  ASSERT_TRUE(builder.Append(bytes).ok());
  ASSERT_TRUE(builder.Append("123").ok());
  const auto array = builder.Finish();
  ASSERT_TRUE(array.ok()) << array.status();
  const auto converter = MakeIdentityConverter();

  auto* binary_value = reinterpret_cast<bytea*>(GetDatumFromArrow(BYTEAOID, *array, 0, converter, false));
  absl::Cleanup binary_cleanup = [binary_value] { pfree(binary_value); };
  EXPECT_EQ(StringViewFromText(binary_value), bytes);

  auto* json_value = reinterpret_cast<text*>(GetDatumFromArrow(JSONOID, *array, 1, converter, false));
  absl::Cleanup json_cleanup = [json_value] { pfree(json_value); };
  EXPECT_EQ(StringViewFromText(json_value), "123");
}

TEST(BridgeTest, ConvertLargeListAtNonzeroOffset) {
  auto values = std::make_shared<arrow::Int32Builder>();
  arrow::LargeListBuilder builder(arrow::default_memory_pool(), values);
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(values->Append(1).ok());
  ASSERT_TRUE(builder.Append().ok());
  ASSERT_TRUE(values->Append(42).ok());
  ASSERT_TRUE(values->Append(-7).ok());
  const auto array = builder.Finish();
  ASSERT_TRUE(array.ok()) << array.status();

  static bool construct_array_called;
  construct_array_called = false;
  SetConstructMdArrayHook([](const Datum* elems, const bool* nulls, int ndims, const int* dims, Oid elem_type) {
    construct_array_called = true;
    ASSERT_EQ(ndims, 1);
    ASSERT_EQ(dims[0], 2);
    EXPECT_EQ(elem_type, INT4OID);
    EXPECT_EQ(nulls, nullptr);
    EXPECT_EQ(DatumGetInt32(elems[0]), 42);
    EXPECT_EQ(DatumGetInt32(elems[1]), -7);
  });
  absl::Cleanup reset_hook = [] { SetConstructMdArrayHook(nullptr); };

  GetDatumFromArrow(INT4ARRAYOID, (*array)->Slice(1, 1), 0, MakeIdentityConverter(), false);
  EXPECT_TRUE(construct_array_called);
}

TEST(BridgeTest, IdentityConverter) {
  CharsetConverter converter = MakeIdentityConverter();
  text* res = converter.proc(converter.context, "abc", 3);
  ASSERT_NE(res, nullptr);
  absl::Cleanup res_cleanup = [res] { pfree(res); };
  EXPECT_EQ(StringViewFromText(res), "abc");
}

TEST(BridgeTest, IconvConverterNoConversion) {
  auto res = InitializeIconv(PG_UTF8);
  ASSERT_EQ(res.status().code(), arrow::StatusCode::OK);
  EXPECT_EQ(*res, nullptr);
}

TEST(BridgeTest, IconvConverterUnsupported) {
  auto res = InitializeIconv(PG_WIN1252);
  ASSERT_NE(res.status().code(), arrow::StatusCode::OK);
}

TEST(BridgeTest, IconvConverter) {
  auto res = InitializeIconv(PG_WIN1251);
  ASSERT_EQ(res.status().code(), arrow::StatusCode::OK);
  ASSERT_NE(*res, nullptr);
  absl::Cleanup res_cleanup = [res] { (void)FinalizeIconv(*res); };
  CharsetConverter conv = MakeIconvConverter(*res);

  text* abc = conv.proc(conv.context, "abc", 3);
  ASSERT_NE(abc, nullptr);
  absl::Cleanup abc_cleanup = [abc] { pfree(abc); };
  EXPECT_EQ(StringViewFromText(abc), "abc");

  // абв in utf-8
  text* russian = conv.proc(conv.context, "\xd0\xb0\xd0\xb1\xd0\xb2", 6);
  ASSERT_NE(russian, nullptr);
  absl::Cleanup russian_cleanup = [russian] { pfree(russian); };
  // абв in cp1251
  EXPECT_EQ(StringViewFromText(russian), "\xe0\xe1\xe2");

  // xüåøx in utf-8
  text* unrepresentable = conv.proc(conv.context, "x\xc3\xbc\xc3\xa5\xc3\xb8x", 8);
  ASSERT_NE(unrepresentable, nullptr);
  absl::Cleanup unrepresentable_cleanup = [unrepresentable] { pfree(unrepresentable); };
  auto unrepresentable_string = StringViewFromText(unrepresentable);
  // iconv may behave differently on different platforms, sometimes substituting
  // unrepresentable symbols with close approximation, otherwise IconvConverter
  // would replace the symbols with '?'. Check that representable symbols are
  // preserved and each of the other symbols are replaced with at least one
  // substitution character
  EXPECT_EQ(unrepresentable_string.front(), 'x');
  EXPECT_EQ(unrepresentable_string.back(), 'x');
  EXPECT_GE(unrepresentable_string.size(), 5);
}

}  // namespace
}  // namespace tea
