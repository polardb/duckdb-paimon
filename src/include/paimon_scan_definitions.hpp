/*-------------------------------------------------------------------------
 *
 * paimon_scan_definitions.hpp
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
 *-------------------------------------------------------------------------
 */

#pragma once

#include <cstdint>

namespace duckdb {

class TableFunction;

enum class PaimonScanDefinitionStatusV1 : int32_t {
	OK = 0,
	INVALID_ARGUMENT = 1,
	VISITOR_REJECTED = 2,
	OUT_OF_MEMORY = 3,
	INTERNAL_ERROR = 4,
};

using PaimonScanDefinitionVisitorV1 = bool (*)(void *context, const TableFunction *definition) noexcept;

} // namespace duckdb

// v1 contract for the optional Linux loadable extension symbol. C linkage names the symbol;
// TableFunction is a C++ ABI object.
//
// Obtain the loaded Paimon ExtensionInfo for the consuming DatabaseInstance. Require a verified
// installation and a nonempty file_path. Acquire an RTLD_NOW | RTLD_NOLOAD reference to that image;
// verify it is the expected mapped file and that the initializer and visitor belong to that image.
// A missing handle or symbol means unavailable. Never resolve through RTLD_DEFAULT or derive the
// trusted module from a candidate scan's callback. A path by itself does not attest mapped bytes.
//
// Before calling, require the CPP footer, matching platform and GetVersionDirectoryName(), and
// producer build provenance establishing the same DuckDB SourceID and C++ ABI as the host. A
// compatible footer alone does not establish SourceID. Decline if metadata mismatch is allowed,
// or if provenance is absent. This API does not relax the host's extension signature policy.
//
// v1 yields exactly the path (VARCHAR) and warehouse/database/table (three VARCHARs) definitions,
// without catalog qualification. Order is unspecified. An incompatible change to this inventory,
// calling convention or result statuses requires a new symbol version. Accept only OK with both
// expected definitions once, including their complete signatures (v1 has no parameter defaults). An unknown status or
// missing, duplicate or unrecognized definition is failure. For each candidate, compare the full signature, semantic
// flags, all relevant callback slots (including nulls), and function_info against one trusted definition. For a bound
// scan check its effective callbacks and flags as well as its declared definition. Neither a matching name nor callback
// membership in one module suffices.
//
// The borrowed definition is valid during the callback only. Keep the module loaded while using
// or destroying copies. A false visitor result stops traversal immediately. Discard all staged
// copies on any failure. INVALID_ARGUMENT is a caller error, VISITOR_REJECTED is caller refusal,
// OUT_OF_MEMORY is retryable and must not be cached as a provider verdict, and INTERNAL_ERROR
// rejects the attempt. No callback binds a query or opens a scan on behalf of the producer.
//
// Successful references may be cached per database instance and verified loaded image, with the
// image retained until their final use and destruction. Discover already loaded Paimon through
// the manager with the host's load synchronization. For a later LOAD use OnExtensionLoaded,
// after the manager records the path. Do not reacquire the load lock inside that callback.
extern "C" duckdb::PaimonScanDefinitionStatusV1
paimon_visit_scan_definitions_v1(void *context, duckdb::PaimonScanDefinitionVisitorV1 visitor) noexcept;
