/*-------------------------------------------------------------------------
 *
 * paimon_scan_definitions.cpp
 *
 * Copyright (c) 2026, Alibaba Group Holding Limited
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * IDENTIFICATION
 *    test/cpp/paimon_scan_definitions.cpp
 *
 *-------------------------------------------------------------------------
 */

#include "paimon_scan_definitions.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "catch.hpp"

#include <array>
#include <dlfcn.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <tuple>

using namespace duckdb;

static void SQL(Connection &connection, const string &sql) {
	auto result = connection.Query(sql);
	INFO((result->HasError() ? result->GetError() : ""));
	REQUIRE_FALSE(result->HasError());
}

using Status = PaimonScanDefinitionStatusV1;

static_assert(static_cast<int32_t>(Status::OK) == 0);
static_assert(static_cast<int32_t>(Status::INVALID_ARGUMENT) == 1);
static_assert(static_cast<int32_t>(Status::VISITOR_REJECTED) == 2);
static_assert(static_cast<int32_t>(Status::OUT_OF_MEMORY) == 3);
static_assert(static_cast<int32_t>(Status::INTERNAL_ERROR) == 4);

static bool Compatible(const DatabaseInstance &db, ParsedExtensionMetaData footer, const string &provider_source_id) {
	return !Settings::Get<AllowExtensionsMetadataMismatchSetting>(db) && footer.AppearsValid() &&
	       footer.abi_type == ExtensionABIType::CPP && footer.platform == DuckDB::Platform() &&
	       footer.duckdb_version == ExtensionHelper::GetVersionDirectoryName() && !provider_source_id.empty() &&
	       provider_source_id == DuckDB::SourceID();
}

static unique_ptr<FunctionData> UnexpectedBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                               vector<Identifier> &) {
	throw InternalException("Test overload must not bind");
}

static void UnexpectedScan(ClientContext &, TableFunctionInput &, DataChunk &) {
	throw InternalException("Test overload must not execute");
}

TEST_CASE("Paimon scan definitions match normal dynamic registration", "[paimon][scan_definitions]") {
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", Value::BOOLEAN(true));
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto &manager = ExtensionManager::Get(*db.instance);
	REQUIRE_FALSE(manager.ExtensionIsLoaded("paimon"));
	std::unique_ptr<void, decltype(&dlclose)> absent(dlopen(PAIMON_TEST_LOADABLE_PATH, RTLD_NOW | RTLD_NOLOAD),
	                                                 dlclose);
	REQUIRE_FALSE(absent);

	SQL(connection, "LOAD " + Value(PAIMON_TEST_LOADABLE_PATH).ToSQLString());
	auto info = manager.GetExtensionInfo("paimon");
	REQUIRE(info);
	REQUIRE(info->is_loaded);
	REQUIRE(info->file_path == std::filesystem::canonical(PAIMON_TEST_LOADABLE_PATH).string());

	std::ifstream file(info->file_path, std::ios::binary | std::ios::ate);
	std::array<char, ParsedExtensionMetaData::FOOTER_SIZE> bytes;
	REQUIRE(file.tellg() >= static_cast<std::streamoff>(bytes.size()));
	file.seekg(-static_cast<std::streamoff>(bytes.size()), std::ios::end);
	REQUIRE(file.read(bytes.data(), bytes.size()));
	auto footer = ExtensionHelper::ParseExtensionMetaData(bytes.data());
	REQUIRE(Compatible(*db.instance, footer, PAIMON_TEST_DUCKDB_SOURCE_ID));
	CHECK_FALSE(Compatible(*db.instance, footer, ""));
	CHECK_FALSE(Compatible(*db.instance, footer, "wrong-source"));
	auto wrong_version = footer;
	wrong_version.duckdb_version.clear();
	CHECK_FALSE(Compatible(*db.instance, wrong_version, PAIMON_TEST_DUCKDB_SOURCE_ID));
	auto wrong_abi = footer;
	wrong_abi.abi_type = ExtensionABIType::UNKNOWN;
	CHECK_FALSE(Compatible(*db.instance, wrong_abi, PAIMON_TEST_DUCKDB_SOURCE_ID));
	DBConfig loose_config;
	loose_config.SetOptionByName("allow_extensions_metadata_mismatch", Value::BOOLEAN(true));
	DuckDB loose_db(nullptr, &loose_config);
	CHECK_FALSE(Compatible(*loose_db.instance, footer, PAIMON_TEST_DUCKDB_SOURCE_ID));

	std::unique_ptr<void, decltype(&dlclose)> module(dlopen(info->file_path.c_str(), RTLD_NOW | RTLD_NOLOAD), dlclose);
	REQUIRE(module);
	auto visit = reinterpret_cast<decltype(&paimon_visit_scan_definitions_v1)>(
	    dlsym(module.get(), "paimon_visit_scan_definitions_v1"));
	REQUIRE(visit);
	Dl_info init_origin {}, visit_origin {};
	auto init = dlsym(module.get(), "paimon_duckdb_cpp_init");
	REQUIRE(init);
	REQUIRE(dladdr(init, &init_origin));
	REQUIRE(dladdr(reinterpret_cast<const void *>(visit), &visit_origin));
	REQUIRE(init_origin.dli_fbase == visit_origin.dli_fbase);
	REQUIRE(std::filesystem::equivalent(init_origin.dli_fname, info->file_path));
	REQUIRE(std::filesystem::equivalent(visit_origin.dli_fname, info->file_path));
	REQUIRE(visit(nullptr, nullptr) == PaimonScanDefinitionStatusV1::INVALID_ARGUMENT);

	ExtensionLoader loader(*db.instance, "paimon");
	auto &functions = loader.GetTableFunction("paimon_scan").functions;
	REQUIRE(functions.Size() == 2);
	auto &context = *connection.context;
	auto path = functions.GetFunctionByArguments(context, {LogicalType::VARCHAR});
	auto three =
	    functions.GetFunctionByArguments(context, {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR});
	Dl_info callback_origin {};
	REQUIRE(dladdr(reinterpret_cast<const void *>(path->get_bind_info), &callback_origin));
	REQUIRE(callback_origin.dli_fbase == visit_origin.dli_fbase);
	SQL(connection, "ATTACH " + Value(PAIMON_FIXTURE_DIR).ToSQLString() + " AS pm (TYPE paimon)");
	connection.BeginTransaction();
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName("pm", "testdb", "testtbl"));
	auto &table = Catalog::GetEntry(context, lookup).Cast<TableCatalogEntry>();
	unique_ptr<FunctionData> bind_data;
	auto attached = table.GetScanFunction(context, bind_data);
	REQUIRE(bind_data);
	connection.Rollback();

	auto properties = [](const BaseTableFunction &f) {
		return std::tie(f.function, f.bind, f.bind_replace, f.bind_operator, f.init_global, f.init_local,
		                f.in_out_function, f.in_out_function_final, f.statistics, f.statistics_extended, f.dependency,
		                f.cardinality, f.get_metrics, f.pushdown_complex_filter, f.pushdown_expression, f.to_string,
		                f.to_sql, f.table_scan_progress, f.get_partition_data, f.get_bind_info, f.get_table_entry,
		                f.projection_expression_pushdown, f.get_multi_file_reader, f.supports_pushdown_type,
		                f.supports_pushdown_extract, f.is_repeatable, f.get_partition_info, f.get_partition_stats,
		                f.get_virtual_columns, f.get_row_id_columns, f.set_scan_order, f.set_partitions_to_scan,
		                f.serialize, f.deserialize, f.verify_serialization, f.projection_pushdown, f.filter_pushdown,
		                f.filter_prune, f.sampling_pushdown, f.late_materialization, f.return_type, f.call_return_type,
		                f.function_info, f.order_preservation_type, f.global_initialization, f.parallelism);
	};
	auto identical = [&](const TableFunction &a, const TableFunction &b) {
		const auto &signature = a.GetSignature();
		const auto &other = b.GetSignature();
		if (signature != other || properties(a) != properties(b)) {
			return false;
		}
		// DuckDB's signature equality omits explicit namedness and parameter defaults.
		for (idx_t i = 0; i < signature.GetParameterCount(); ++i) {
			const auto &param = signature.GetParameter(i);
			const auto &peer = other.GetParameter(i);
			if (param.IsNamed() != peer.IsNamed() || param.HasDefaultValue() || peer.HasDefaultValue()) {
				return false;
			}
		}
		return true;
	};
	REQUIRE(identical(attached, *three));

	TableFunctionSet extra("paimon_scan");
	extra.AddFunction(TableFunction({LogicalType::INTEGER}, UnexpectedScan, UnexpectedBind));
	loader.AddFunctionOverload(std::move(extra));
	REQUIRE(functions.Size() == 3);
	auto foreign = functions.GetFunctionByArguments(context, {LogicalType::INTEGER});
	Dl_info foreign_origin {};
	REQUIRE(dladdr(reinterpret_cast<const void *>(foreign->bind), &foreign_origin));
	REQUIRE(foreign_origin.dli_fbase != visit_origin.dli_fbase);

	struct State {
		const TableFunction &path;
		const TableFunction &three;
		decltype(identical) &matches;
		idx_t seen = 0;
		idx_t reject_after = 0;
		bool path_seen = false;
		bool three_seen = false;
		vector<TableFunction> staged;
	};
	auto visitor = [](void *data, const TableFunction *function) noexcept {
		auto &state = *static_cast<State *>(data);
		try {
			++state.seen;
			if (state.matches(*function, state.path) && !state.path_seen) {
				state.path_seen = true;
			} else if (state.matches(*function, state.three) && !state.three_seen) {
				state.three_seen = true;
			} else {
				return false;
			}
			if (state.seen == state.reject_after) {
				return false;
			}
			state.staged.push_back(*function);
			return true;
		} catch (...) {
			return false;
		}
	};
	vector<TableFunction> published;
	auto publish = [&](Status status, State &state) {
		if (status != Status::OK || state.seen != 2 || !state.path_seen || !state.three_seen ||
		    state.staged.size() != 2) {
			return false;
		}
		published = std::move(state.staged);
		return true;
	};

	for (idx_t stop : {1, 2}) {
		State rejected {*path, *three, identical};
		rejected.reject_after = stop;
		const auto status = visit(&rejected, visitor);
		REQUIRE(status == Status::VISITOR_REJECTED);
		REQUIRE(rejected.seen == stop);
		REQUIRE(rejected.staged.size() == stop - 1);
		CHECK_FALSE(publish(status, rejected));
		CHECK_FALSE(publish(Status::OK, rejected));
		REQUIRE(published.empty());
	}
	State state {*path, *three, identical};
	const auto status = visit(&state, visitor);
	REQUIRE(status == Status::OK);
	CHECK_FALSE(publish(static_cast<Status>(99), state));
	REQUIRE(published.empty());
	REQUIRE(publish(status, state));
	REQUIRE(published.size() == 2);
	BoundTableFunction replaced(*path);
	REQUIRE(properties(replaced) == properties(*path));
	REQUIRE(identical(*replaced.GetDefinition(), *path));
	replaced.function = UnexpectedScan;
	REQUIRE(replaced.get_bind_info == path->get_bind_info);
	auto changed_default = *path;
	changed_default.GetSignature().GetParameter(0).SetDefaultValue(Value("unused-test-default"));
	REQUIRE(changed_default.GetSignature() == path->GetSignature());
	auto changed_call = *path;
	changed_call.call_return_type = StatementReturnType::NOTHING;
	REQUIRE(changed_call.call_return_type != path->call_return_type);
	for (const auto &definition : published) {
		CHECK_FALSE(identical(definition, *foreign));
		CHECK_FALSE(properties(definition) == properties(replaced));
		CHECK_FALSE(identical(definition, changed_default));
		CHECK_FALSE(identical(definition, changed_call));
	}
	auto result = connection.Query("SELECT count(*) FROM paimon_scan(" +
	                               Value(string(PAIMON_FIXTURE_DIR) + "/testdb.db/testtbl").ToSQLString() +
	                               ", snapshot_from_id = 3)");
	REQUIRE_FALSE(result->HasError());
	auto chunk = result->Fetch();
	REQUIRE(chunk);
	REQUIRE(chunk->size() == 1);
	REQUIRE(chunk->GetValue(0, 0).GetValue<int64_t>() == 9);
}
