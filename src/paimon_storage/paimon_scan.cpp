/*-------------------------------------------------------------------------
 *
 * paimon_scan.cpp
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
 *	  src/paimon_storage/paimon_scan.cpp
 *
 *-------------------------------------------------------------------------
 */

#include "duckdb.hpp"
#include <chrono>
#include <mutex>
#include <unordered_map>
#include "duckdb/common/constants.hpp"
#include "duckdb/function/partition_stats.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "paimon_catalog.hpp"
#include "paimon_functions.hpp"
#include "paimon_type_utils.hpp"
#include "paimon_snapshot_resolver.hpp"
#include "paimon_read_target.hpp"

#include "paimon/api.h"
#include "paimon/cache/cache.h"
#include "paimon/catalog/identifier.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/schema/schema.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/file_system_factory.h"

#include <string>

namespace duckdb {

// Execution states share only this immutable description, never a consumed reader.
struct PaimonBoundRead {
	string table_data_path;
	string branch;
	string table_schema_json;
	map<string, string> options;
	std::optional<int64_t> snapshot_id;
	int64_t read_schema_id;
	std::optional<paimon::Status> deferred_error;
};

struct PaimonScanBindData : public TableFunctionData {
public:
	bool SupportStatementCache() const override {
		return false;
	}
	void CheckReadable() const {
		if (bound_read.deferred_error) {
			throw NotImplementedException(bound_read.deferred_error->ToString());
		}
	}
	PaimonTablePath path;

	ArrowTableSchema arrow_table;

	std::shared_ptr<paimon::Predicate> predicates = nullptr;

	vector<string> part_keys;
	std::vector<std::map<std::string, std::string>> part_filters;
	// Snapshot metadata supplies an exact count for unfiltered COUNT(*), so the
	// partition-stats path can skip planning manifests entirely.
	std::optional<int64_t> exact_row_count;
	// Debug-only test hook: assert the planned split count before any
	// reader-level or DuckDB-level filtering can affect the result.
	std::optional<idx_t> debug_expected_splits;

	PaimonBoundRead bound_read;
	std::vector<std::string> field_names;
	std::vector<paimon::FieldType> field_types;

	const string &ReadPath() const {
		return bound_read.table_data_path;
	}
	const string &ReadSchema() const {
		return bound_read.table_schema_json;
	}
	const map<string, string> &ReadOptions() const {
		return bound_read.options;
	}
	const string &ReadBranch() const {
		return bound_read.branch;
	}
};

struct ConvertedPredicate {
	std::shared_ptr<paimon::Predicate> predicate;
	// True when predicate is semantically equivalent to the source expression;
	// false when unconvertible conditions were dropped (sound as a superset
	// filter, but unsafe to negate under NOT).
	bool exact = true;

	explicit operator bool() const {
		return predicate != nullptr;
	}
};

struct PaimonPredicateConverter {
	const LogicalGet &get;
	const std::vector<paimon::FieldType> &field_types;
	// LogicalGet names may be SQL aliases. Match the bound field type and name by schema ordinal.
	const std::vector<std::string> &field_names;

	ConvertedPredicate Convert(const Expression &expr) const {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::BOUND_COMPARISON:
			return {ConvertComparison(expr.Cast<BoundComparisonExpression>()), true};
		case ExpressionClass::BOUND_CONJUNCTION:
			return ConvertConjunction(expr.Cast<BoundConjunctionExpression>());
		case ExpressionClass::BOUND_BETWEEN:
			return {ConvertBetween(expr.Cast<BoundBetweenExpression>()), true};
		case ExpressionClass::BOUND_OPERATOR:
			return ConvertOperator(expr.Cast<BoundOperatorExpression>());
		case ExpressionClass::BOUND_FUNCTION:
			return {ConvertFunction(expr.Cast<BoundFunctionExpression>()), true};
		default:
			return {};
		}
	}

private:
	// Mirror paimon-cpp's PredicateValidator::ValidateDataTypeWithSchemaAndPredicate.
	paimon::FieldType PredicateFieldType(idx_t field_index) const {
		if (field_index >= field_types.size()) {
			return paimon::FieldType::UNKNOWN;
		}
		switch (field_types[field_index]) {
		case paimon::FieldType::BOOLEAN:
		case paimon::FieldType::TINYINT:
		case paimon::FieldType::SMALLINT:
		case paimon::FieldType::INT:
		case paimon::FieldType::BIGINT:
		case paimon::FieldType::FLOAT:
		case paimon::FieldType::DOUBLE:
		case paimon::FieldType::STRING:
		case paimon::FieldType::BINARY:
		case paimon::FieldType::TIMESTAMP:
		case paimon::FieldType::DECIMAL:
		case paimon::FieldType::DATE:
			return field_types[field_index];
		default:
			return paimon::FieldType::UNKNOWN;
		}
	}

	std::shared_ptr<paimon::Predicate> ConvertComparison(const BoundComparisonExpression &comp) const {
		// early exit: only handle comparison types supported by paimon-cpp
		switch (comp.type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			break;
		default:
			return nullptr;
		}

		// normalize to col OP constant
		Expression *col_expr = nullptr;
		Expression *const_expr = nullptr;
		ExpressionType comparison_type = comp.type;

		if (comp.left->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		    comp.right->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			col_expr = comp.left.get();
			const_expr = comp.right.get();
		} else if (comp.left->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		           comp.right->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			col_expr = comp.right.get();
			const_expr = comp.left.get();
			comparison_type = FlipComparisonExpression(comp.type);
		} else {
			return nullptr;
		}

		auto filter_binding_idx = col_expr->Cast<BoundColumnRefExpression>().binding.column_index;
		auto col_idx = get.GetColumnIds()[filter_binding_idx];
		auto field_index = col_idx.GetPrimaryIndex();

		auto val = const_expr->Cast<BoundConstantExpression>().value;
		auto paimon_type = PredicateFieldType(field_index);
		auto literal = PaimonTypeUtils::ConvertLiteral(val, paimon_type);
		if (!literal) {
			return nullptr;
		}

		auto &field_name = field_names.at(field_index);

		switch (comparison_type) {
		case ExpressionType::COMPARE_EQUAL:
			return paimon::PredicateBuilder::Equal(field_index, field_name, paimon_type, literal.value());
		case ExpressionType::COMPARE_NOTEQUAL:
			return paimon::PredicateBuilder::NotEqual(field_index, field_name, paimon_type, literal.value());
		case ExpressionType::COMPARE_LESSTHAN:
			return paimon::PredicateBuilder::LessThan(field_index, field_name, paimon_type, literal.value());
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return paimon::PredicateBuilder::LessOrEqual(field_index, field_name, paimon_type, literal.value());
		case ExpressionType::COMPARE_GREATERTHAN:
			return paimon::PredicateBuilder::GreaterThan(field_index, field_name, paimon_type, literal.value());
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return paimon::PredicateBuilder::GreaterOrEqual(field_index, field_name, paimon_type, literal.value());
		default:
			return nullptr;
		}
	}

	std::shared_ptr<paimon::Predicate> ConvertBetween(const BoundBetweenExpression &between) const {
		if (between.input->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    between.lower->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
		    between.upper->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return nullptr;
		}

		auto filter_binding_idx = between.input->Cast<BoundColumnRefExpression>().binding.column_index;
		auto col_idx = get.GetColumnIds()[filter_binding_idx];
		auto field_index = col_idx.GetPrimaryIndex();
		auto paimon_type = PredicateFieldType(field_index);

		auto lower_literal =
		    PaimonTypeUtils::ConvertLiteral(between.lower->Cast<BoundConstantExpression>().value, paimon_type);
		auto upper_literal =
		    PaimonTypeUtils::ConvertLiteral(between.upper->Cast<BoundConstantExpression>().value, paimon_type);
		if (!lower_literal || !upper_literal) {
			return nullptr;
		}

		auto &field_name = field_names.at(field_index);

		// Decompose into two comparison predicates combined with AND.  paimon-cpp's
		// Between() is itself just GreaterOrEqual + LessOrEqual + And, so there is no
		// benefit in special-casing inclusive bounds — this unified path handles every
		// combination (inclusive, exclusive, or mixed) produced by the optimizer.
		auto lower_pred =
		    between.lower_inclusive
		        ? paimon::PredicateBuilder::GreaterOrEqual(field_index, field_name, paimon_type, lower_literal.value())
		        : paimon::PredicateBuilder::GreaterThan(field_index, field_name, paimon_type, lower_literal.value());
		auto upper_pred =
		    between.upper_inclusive
		        ? paimon::PredicateBuilder::LessOrEqual(field_index, field_name, paimon_type, upper_literal.value())
		        : paimon::PredicateBuilder::LessThan(field_index, field_name, paimon_type, upper_literal.value());
		auto result = paimon::PredicateBuilder::And({lower_pred, upper_pred});
		return result.ok() ? std::move(result.value()) : nullptr;
	}

	ConvertedPredicate ConvertOperator(const BoundOperatorExpression &op) const {
		// Validate children count per operator type.
		switch (op.type) {
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			D_ASSERT(op.children.size() >= 2);
			break;
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
		case ExpressionType::OPERATOR_NOT:
			D_ASSERT(op.children.size() == 1);
			break;
		default:
			return {};
		}

		// NOT wraps an arbitrary sub-expression; handle it before the column-ref gate.
		// Negating a partial (weakened) predicate would produce a stronger predicate
		// that can prune matching rows, so require an exact conversion under NOT.
		if (op.type == ExpressionType::OPERATOR_NOT) {
			auto child = Convert(*op.children[0]);
			if (!child || !child.exact) {
				return {};
			}
			auto result = paimon::PredicateBuilder::Not(child.predicate);
			return result.ok() ? ConvertedPredicate {std::move(result.value()), true} : ConvertedPredicate {};
		}

		// From here on, the first child must be a column reference.
		if (op.children[0]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return {};
		}

		// Get column index and name.
		auto filter_binding_idx = op.children[0]->Cast<BoundColumnRefExpression>().binding.column_index;
		auto col_idx = get.GetColumnIds()[filter_binding_idx];
		auto field_index = col_idx.GetPrimaryIndex();
		auto paimon_type = PredicateFieldType(field_index);
		if (paimon_type == paimon::FieldType::UNKNOWN) {
			return {};
		}
		auto &field_name = field_names.at(field_index);

		switch (op.type) {
		case ExpressionType::OPERATOR_IS_NULL:
			return {paimon::PredicateBuilder::IsNull(field_index, field_name, paimon_type), true};
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return {paimon::PredicateBuilder::IsNotNull(field_index, field_name, paimon_type), true};
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN: {
			// Collect literals from children[1..n].
			std::vector<paimon::Literal> literals;
			bool exact = true;
			for (idx_t i = 1; i < op.children.size(); i++) {
				if (op.children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
					// Best effort pushdown.
					if (op.type == ExpressionType::COMPARE_NOT_IN) {
						exact = false;
						continue;
					} else {
						return {};
					}
				}

				auto val = op.children[i]->Cast<BoundConstantExpression>().value;
				if (val.IsNull()) {
					// Paimon scan validation rejects NULL literals; keep the residual filter.
					return {};
				}
				auto literal = PaimonTypeUtils::ConvertLiteral(val, paimon_type);
				if (!literal) {
					// Same reason as above: best effort pushdown.
					if (op.type == ExpressionType::COMPARE_NOT_IN) {
						exact = false;
						continue;
					} else {
						return {};
					}
				}
				literals.push_back(std::move(literal.value()));
			}

			if (literals.empty()) {
				return {};
			}

			if (op.type == ExpressionType::COMPARE_IN) {
				return {paimon::PredicateBuilder::In(field_index, field_name, paimon_type, literals), true};
			} else {
				return {paimon::PredicateBuilder::NotIn(field_index, field_name, paimon_type, literals), exact};
			}
		}
		default:
			return {};
		}
	}

	ConvertedPredicate ConvertConjunction(const BoundConjunctionExpression &conj) const {
		std::vector<std::shared_ptr<paimon::Predicate>> predicates;
		bool exact = true;

		for (auto &child : conj.children) {
			auto converted = Convert(*child);
			if (converted) {
				exact &= converted.exact;
				predicates.push_back(std::move(converted.predicate));
				continue;
			}

			D_ASSERT(!converted);

			// For AND: skip unconvertible children (they stay in DuckDB's filter,
			// and the result is no longer exact).
			// For OR: the entire OR must be convertible, otherwise give up.
			if (conj.type == ExpressionType::CONJUNCTION_OR) {
				return {};
			}
			exact = false;
		}

		// No predicate parsed.
		if (predicates.empty()) {
			return {};
		}

		if (conj.type == ExpressionType::CONJUNCTION_AND) {
			auto result = paimon::PredicateBuilder::And(predicates);
			return result.ok() ? ConvertedPredicate {std::move(result.value()), exact} : ConvertedPredicate {};
		} else if (conj.type == ExpressionType::CONJUNCTION_OR) {
			auto result = paimon::PredicateBuilder::Or(predicates);
			return result.ok() ? ConvertedPredicate {std::move(result.value()), exact} : ConvertedPredicate {};
		}

		return {};
	}

	// Supported function types for predicate pushdown.
	// DuckDB's LikeOptimizationRule rewrites LIKE into optimized functions:
	//   LIKE 'abc%'  → prefix(col, 'abc')   → StartsWith
	//   LIKE '%abc'  → suffix(col, 'abc')   → EndsWith
	//   LIKE '%abc%' → contains(col, 'abc') → Contains
	// The optimizer strips '%' from the pattern, matching paimon-cpp's expectation.
	// Unrewritten LIKE ('~~') keeps the full pattern (with % and _).
	enum class PushdownFunction : uint8_t { PREFIX, SUFFIX, CONTAINS, LIKE, UNSUPPORTED };

	static PushdownFunction ClassifyFunction(const string &name) {
		if (name == "prefix") {
			return PushdownFunction::PREFIX;
		} else if (name == "suffix") {
			return PushdownFunction::SUFFIX;
		} else if (name == "contains") {
			return PushdownFunction::CONTAINS;
		} else if (name == "~~") {
			return PushdownFunction::LIKE;
		}
		return PushdownFunction::UNSUPPORTED;
	}

	std::shared_ptr<paimon::Predicate> ConvertFunction(const BoundFunctionExpression &func) const {
		// Gate: reject unsupported functions early.
		auto func_type = ClassifyFunction(func.function.name);
		if (func_type == PushdownFunction::UNSUPPORTED) {
			return nullptr;
		}

		// All supported functions need at least a column ref as the first argument.
		D_ASSERT(func.children.size() >= 1);
		if (func.children[0]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return nullptr;
		}

		// Extract column metadata.
		auto filter_binding_idx = func.children[0]->Cast<BoundColumnRefExpression>().binding.column_index;
		auto col_idx = get.GetColumnIds()[filter_binding_idx];
		auto field_index = col_idx.GetPrimaryIndex();
		auto &field_name = field_names.at(field_index);
		auto paimon_type = PredicateFieldType(field_index);

		// Per-category validation and argument extraction.
		std::optional<paimon::Literal> pattern_literal;

		switch (func_type) {
		case PushdownFunction::PREFIX:
		case PushdownFunction::SUFFIX:
		case PushdownFunction::CONTAINS:
		case PushdownFunction::LIKE: {
			// LIKE-family: require STRING field and a constant pattern argument.
			if (paimon_type != paimon::FieldType::STRING) {
				return nullptr;
			}
			D_ASSERT(func.children.size() == 2);
			if (func.children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
				return nullptr;
			}

			auto &pattern_value = func.children[1]->Cast<BoundConstantExpression>().value;
			if (pattern_value.IsNull()) {
				return nullptr;
			}
			if (func_type == PushdownFunction::LIKE) {
				// DuckDB's default LIKE treats '\' as a literal character and lets '_'
				// match line terminators, whereas paimon-cpp's Like and Arrow's
				// match_like treat '\' as an escape character (and paimon-cpp excludes
				// line terminators from '_'). Skip pushdown when the pattern contains
				// '\' or '_'.
				auto pattern_str = pattern_value.GetValue<string>();
				if (pattern_str.find('\\') != string::npos || pattern_str.find('_') != string::npos) {
					return nullptr;
				}
			}
			pattern_literal = PaimonTypeUtils::ConvertLiteral(pattern_value, paimon_type);
			if (!pattern_literal) {
				return nullptr;
			}
			break;
		}
		default:
			return nullptr;
		}

		// Dispatch to the corresponding paimon-cpp predicate builder.
		switch (func_type) {
		case PushdownFunction::PREFIX: {
			auto result =
			    paimon::PredicateBuilder::StartsWith(field_index, field_name, paimon_type, pattern_literal.value());
			return result.ok() ? std::move(result.value()) : nullptr;
		}
		case PushdownFunction::SUFFIX: {
			auto result =
			    paimon::PredicateBuilder::EndsWith(field_index, field_name, paimon_type, pattern_literal.value());
			return result.ok() ? std::move(result.value()) : nullptr;
		}
		case PushdownFunction::CONTAINS: {
			auto result =
			    paimon::PredicateBuilder::Contains(field_index, field_name, paimon_type, pattern_literal.value());
			return result.ok() ? std::move(result.value()) : nullptr;
		}
		case PushdownFunction::LIKE: {
			auto result = paimon::PredicateBuilder::Like(field_index, field_name, paimon_type, pattern_literal.value());
			return result.ok() ? std::move(result.value()) : nullptr;
		}
		default:
			return nullptr;
		}
	}
};

static bool TryExtractPartitionFilter(const Expression &expr, const PaimonPredicateConverter &converter,
                                      const unordered_set<string> &part_keys, map<string, string> &part_filter) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_COMPARISON: {
		auto &comp = expr.Cast<BoundComparisonExpression>();
		if (comp.type != ExpressionType::COMPARE_EQUAL) {
			break;
		}

		Expression *col_expr = nullptr;
		Expression *const_expr = nullptr;

		if (comp.left->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		    comp.right->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			col_expr = comp.left.get();
			const_expr = comp.right.get();
		} else if (comp.left->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		           comp.right->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			col_expr = comp.right.get();
			const_expr = comp.left.get();
		} else {
			break;
		}

		auto col_idx = converter.get.GetColumnIds()[col_expr->Cast<BoundColumnRefExpression>().binding.column_index];
		auto &col_name = converter.field_names.at(col_idx.GetPrimaryIndex());

		// Only extract filters on partition key columns.
		if (part_keys.find(col_name) == part_keys.end()) {
			break;
		}

		// NULL partition values cannot be used for partition pruning.
		auto &val = const_expr->Cast<BoundConstantExpression>().value;
		if (val.IsNull()) {
			break;
		}

		part_filter[col_name] = val.ToString();
		return true;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = expr.Cast<BoundConjunctionExpression>();
		// OR is handled by the outer TryExtractPartitionFilters.
		if (conj.type != ExpressionType::CONJUNCTION_AND) {
			break;
		}
		bool matched = false;
		for (auto &child : conj.children) {
			// An AND branch may mix partition and non-partition predicates.
			// Keep any partition constraints we can extract and leave the
			// original expression for DuckDB to re-check.
			if (TryExtractPartitionFilter(*child, converter, part_keys, part_filter)) {
				matched = true;
			}
		}
		return matched;
	}
	default:
		break;
	}
	return false;
}

static vector<map<string, string>> TryExtractPartitionFilters(const Expression &filter,
                                                              const PaimonPredicateConverter &converter,
                                                              const unordered_set<string> &part_keys) {
	switch (filter.GetExpressionClass()) {
	// Single comparison: extract as one partition filter.
	case ExpressionClass::BOUND_COMPARISON: {
		map<string, string> part_filter;
		if (TryExtractPartitionFilter(filter, converter, part_keys, part_filter)) {
			return {std::move(part_filter)};
		}
		break;
	}
	// AND: collect all conjuncts into one filter.
	// OR: each disjunct becomes a separate filter; bail out if any fails.
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj = filter.Cast<BoundConjunctionExpression>();
		if (conj.type == ExpressionType::CONJUNCTION_AND) {
			map<string, string> part_filter;
			if (TryExtractPartitionFilter(filter, converter, part_keys, part_filter)) {
				return {std::move(part_filter)};
			}
		} else if (conj.type == ExpressionType::CONJUNCTION_OR) {
			vector<map<string, string>> filters;
			for (auto &child : conj.children) {
				map<string, string> part_filter;
				if (!TryExtractPartitionFilter(*child, converter, part_keys, part_filter)) {
					return {};
				}
				filters.push_back(std::move(part_filter));
			}
			return filters;
		}
		break;
	}
	default:
		break;
	}
	return {};
}

static void PaimonPushdownFilter(ClientContext &context, LogicalGet &get, FunctionData *bind_data,
                                 vector<unique_ptr<Expression>> &filters) {
	auto &bind = bind_data->Cast<PaimonScanBindData>();
	std::vector<std::shared_ptr<paimon::Predicate>> predicates;

	PaimonPredicateConverter converter {get, bind.field_types, bind.field_names};
	for (idx_t i = 0; i < filters.size(); i++) {
		auto converted = converter.Convert(*filters[i]);
		if (converted) {
			predicates.push_back(std::move(converted.predicate));
		}

		// We do not remove the filter from DuckDB's filter list here.
		// Although the predicate has been pushed down to paimon-cpp,
		// paimon-cpp performs predicate pushdown on a best-effort basis,
		// which means it may return more rows than expected.
		// Therefore, DuckDB must retain the filter in its execution plan
		// to ensure correctness by re-evaluating the predicate.
	}

	if (!predicates.empty()) {
		auto top_predicate = paimon::PredicateBuilder::And(predicates);
		if (!top_predicate.ok()) {
			throw IOException(top_predicate.status().ToString());
		}
		bind.predicates = std::move(top_predicate.value());
	} else {
		bind.predicates = nullptr;
	}
	bind.part_filters.clear();

	// Extract equality conditions on partition keys into a separate structure
	// so that paimon-cpp can prune entire partitions during scan planning,
	// before any data files are read.
	//
	// The top-level filters vector has AND semantics (DuckDB splits
	// conjuncts into separate entries).  Each entry may yield one filter
	// map (simple equality) or multiple maps (from OR).  We compute the
	// cross-product across entries and merge maps within each combination,
	// mirroring the manual And() applied for predicate pushdown above.
	if (!bind.part_keys.empty()) {
		unordered_set<string> part_keys(bind.part_keys.begin(), bind.part_keys.end());

		vector<vector<map<string, string>>> per_expr;
		for (idx_t i = 0; i < filters.size(); i++) {
			auto part_filter = TryExtractPartitionFilters(*filters[i], converter, part_keys);
			// Filters unrelated to partition keys produce an empty vector
			// and are excluded from the cross-product below.
			if (!part_filter.empty()) {
				per_expr.push_back(std::move(part_filter));
			}
		}

		// Cross-product: per_expr entries have AND semantics (from
		// DuckDB's top-level conjunct split), while maps within each
		// entry have OR semantics.  Expanding AND-of-ORs into OR-of-ANDs
		// (DNF) is a cartesian product that merges maps pairwise.
		//
		// If a pair assigns different values to the same partition key,
		// that DNF branch is impossible and should be skipped; assigning
		// the same value twice is fine.
		if (!per_expr.empty()) {
			auto merge_part_filter = [](const map<string, string> &existing, const map<string, string> &incoming,
			                            map<string, string> &merged) {
				merged = existing;
				for (auto &entry : incoming) {
					auto inserted = merged.insert(entry);
					// insert() does not overwrite an existing key. If the key
					// already exists with a different value, this AND branch is
					// contradictory; the same value is just a duplicate filter.
					if (!inserted.second && inserted.first->second != entry.second) {
						return false;
					}
				}
				return true;
			};

			vector<map<string, string>> combined = std::move(per_expr[0]);
			for (idx_t i = 1; i < per_expr.size(); i++) {
				vector<map<string, string>> next;
				for (auto &existing : combined) {
					for (auto &incoming : per_expr[i]) {
						map<string, string> merged;
						if (merge_part_filter(existing, incoming, merged)) {
							next.push_back(std::move(merged));
						}
					}
				}
				combined = std::move(next);
			}
			bind.part_filters = std::move(combined);
		}
	}
}

static std::shared_ptr<paimon::Cache> GetPaimonScanCache() {
	static auto cache = paimon::CreateLruCache(256LL * 1024 * 1024);
	return cache;
}

static bool IsRemotePaimonPath(const std::string &path) {
	return StringUtil::StartsWith(path, "s3://") || StringUtil::StartsWith(path, "oss://");
}

static paimon::Result<std::unique_ptr<paimon::TableScan>>
CreatePaimonScanner(const string &path, const string &schema, const map<string, string> &options,
                    const std::shared_ptr<paimon::Predicate> &predicate = nullptr,
                    const std::vector<std::map<std::string, std::string>> &part_filters = {}) {
	paimon::ScanContextBuilder builder(path);
	builder.SetOptions(options).SetTableSchema(schema).SetPredicate(predicate).WithCache(GetPaimonScanCache());
	if (!part_filters.empty()) {
		builder.SetPartitionFilter(part_filters);
	}
	auto context = builder.Finish();
	if (!context.ok()) {
		return context.status();
	}
	return paimon::TableScan::Create(std::move(context).value());
}

static paimon::Result<std::shared_ptr<paimon::Plan>>
CreatePaimonPlan(const string &path, const string &schema, const map<string, string> &options,
                 const std::shared_ptr<paimon::Predicate> &predicate = nullptr,
                 const std::vector<std::map<std::string, std::string>> &part_filters = {}) {
	auto scanner = CreatePaimonScanner(path, schema, options, predicate, part_filters);
	if (!scanner.ok()) {
		return scanner.status();
	}
	return scanner.value()->CreatePlan();
}

// Keep native selectors in the schema JSON intact, but override their dispatch
// with an explicit full-snapshot mode in every subsequent scan/read context.
static map<string, string> ResolvePaimonOptions(const paimon::DataSchema &schema, const map<string, string> &overrides,
                                                const string &branch) {
	auto options = schema.Options();
	for (const auto &entry : overrides) {
		options[entry.first] = entry.second;
	}
	options["branch"] = branch;
	auto fallback = options.find("scan.fallback-branch");
	if (fallback != options.end()) {
		if (!PaimonReadTarget::IsBlank(fallback->second)) {
			throw BinderException("Paimon snapshot binding does not support a non-empty scan.fallback-branch");
		}
		fallback->second.clear();
	}
	if (options.count("scan.tag-name")) {
		throw BinderException("Paimon snapshot binding does not support scan.tag-name");
	}
	auto mode = options.find("scan.mode");
	if (mode != options.end()) {
		mode->second = StringUtil::Lower(mode->second);
	}
	if (mode != options.end() && mode->second != "default" && mode->second != "latest" &&
	    mode->second != "latest-full" && mode->second != "from-snapshot" && mode->second != "from-snapshot-full" &&
	    mode->second != "from-timestamp") {
		throw BinderException("Unsupported Paimon scan mode for snapshot binding");
	}
	const bool has_id = options.count("scan.snapshot-id");
	const auto time_string = options.find("scan.timestamp");
	const bool has_time_string = time_string != options.end() && !time_string->second.empty();
	const bool has_time = options.count("scan.timestamp-millis") || has_time_string;
	if (options.count("scan.timestamp-millis") && has_time_string) {
		throw BinderException("scan.timestamp-millis and scan.timestamp cannot be set at the same time");
	}
	if (has_id && has_time) {
		throw BinderException("Paimon scan cannot combine snapshot and timestamp selectors, including table options");
	}
	const auto mode_name = mode == options.end() ? "default" : mode->second;
	if (mode_name != "default" && ((has_id && mode_name != "from-snapshot" && mode_name != "from-snapshot-full") ||
	                               (has_time && mode_name != "from-timestamp"))) {
		throw BinderException("Paimon scan.mode conflicts with the effective snapshot or timestamp selector");
	}
	if (((mode_name == "from-snapshot" || mode_name == "from-snapshot-full") && !has_id) ||
	    (mode_name == "from-timestamp" && !has_time)) {
		throw BinderException("Paimon scan.mode requires a matching snapshot or timestamp selector");
	}
	if (mode_name == "default" && has_id) {
		options["scan.mode"] = "from-snapshot-full";
	} else if (mode_name == "default" && has_time) {
		options["scan.mode"] = "from-timestamp";
	}
	// Only data-evolution index planning reloads latest schema at this pin.
	// The primary-key index planner honors the supplied schema and snapshot.
	auto evolution = options.find("data-evolution.enabled");
	if (evolution != options.end()) {
		// Match the pinned native boolean parser, including its aliases.
		const auto value = StringUtil::Lower(evolution->second);
		if (value == "true" || value == "t" || value == "yes" || value == "y" || value == "1") {
			options["global-index.enabled"] = "false";
		}
	}
	return options;
}

string PaimonFunctions::GetScanSchema(const FunctionData &data) {
	return data.Cast<PaimonScanBindData>().ReadSchema();
}

struct PaimonFastSnapshot {
	int64_t snapshot_id;
	int64_t schema_id;
	std::optional<int64_t> total_record_count;
};

namespace {
constexpr std::chrono::seconds LATEST_SNAPSHOT_CACHE_TTL(30);
constexpr size_t LATEST_SNAPSHOT_CACHE_MAX_ENTRIES = 64;

struct LatestSnapshotCacheEntry {
	PaimonFastSnapshot snapshot;
	std::chrono::steady_clock::time_point checked_at;
};

std::mutex &LatestSnapshotCacheMutex() {
	static std::mutex mutex;
	return mutex;
}

std::unordered_map<std::string, LatestSnapshotCacheEntry> &LatestSnapshotCache() {
	static std::unordered_map<std::string, LatestSnapshotCacheEntry> cache;
	return cache;
}

std::string LatestSnapshotCacheKey(const std::string &path, const std::string &schema,
                                   const std::map<std::string, std::string> &options) {
	std::string key;
	auto append = [&](const std::string &value) {
		key += std::to_string(value.size());
		key.push_back(':');
		key += value;
	};
	append(path);
	append(schema);
	for (const auto &option : options) {
		append(option.first);
		append(option.second);
	}
	return key;
}

std::optional<PaimonFastSnapshot> GetLatestSnapshot(const std::string &key) {
	std::lock_guard<std::mutex> guard(LatestSnapshotCacheMutex());
	auto &cache = LatestSnapshotCache();
	auto entry = cache.find(key);
	if (entry == cache.end()) {
		return std::nullopt;
	}
	if (std::chrono::steady_clock::now() - entry->second.checked_at >= LATEST_SNAPSHOT_CACHE_TTL) {
		cache.erase(entry);
		return std::nullopt;
	}
	return entry->second.snapshot;
}

void RememberLatestSnapshot(const std::string &key, PaimonFastSnapshot snapshot,
                            std::chrono::steady_clock::time_point checked_at) {
	std::lock_guard<std::mutex> guard(LatestSnapshotCacheMutex());
	auto &cache = LatestSnapshotCache();
	const auto existing = cache.find(key);
	if (existing != cache.end() && existing->second.checked_at > checked_at) {
		return;
	}
	for (auto entry = cache.begin(); entry != cache.end();) {
		if (std::chrono::steady_clock::now() - entry->second.checked_at >= LATEST_SNAPSHOT_CACHE_TTL) {
			entry = cache.erase(entry);
		} else {
			++entry;
		}
	}
	if (cache.size() >= LATEST_SNAPSHOT_CACHE_MAX_ENTRIES && cache.find(key) == cache.end()) {
		cache.erase(cache.begin());
	}
	cache.insert_or_assign(key, LatestSnapshotCacheEntry {snapshot, checked_at});
}
} // namespace

static std::string TrimPaimonText(std::string value) {
	size_t begin = 0;
	while (begin < value.size() && std::isspace(static_cast<unsigned char>(value[begin]))) {
		begin++;
	}
	size_t end = value.size();
	while (end > begin && std::isspace(static_cast<unsigned char>(value[end - 1]))) {
		end--;
	}
	return value.substr(begin, end - begin);
}

static std::string JoinPaimonPath(const std::string &base, const std::string &child) {
	if (base.empty()) {
		return child;
	}
	if (base.back() == '/') {
		return base + child;
	}
	return base + "/" + child;
}

static bool ParsePaimonJsonInteger(const std::string &json, const std::string &key, int64_t *value) {
	auto key_pos = json.find(key);
	if (key_pos == std::string::npos) {
		return false;
	}
	auto colon = json.find(':', key_pos + key.size());
	if (colon == std::string::npos) {
		return false;
	}
	size_t pos = colon + 1;
	while (pos < json.size() && std::isspace(static_cast<unsigned char>(json[pos]))) {
		pos++;
	}
	size_t start = pos;
	while (pos < json.size() && std::isdigit(static_cast<unsigned char>(json[pos]))) {
		pos++;
	}
	if (start == pos) {
		return false;
	}
	auto parsed = PaimonSnapshotResolver::ParseInteger(json.substr(start, pos - start), key);
	if (!parsed.ok()) {
		return false;
	}
	*value = parsed.value();
	return true;
}

// Read snapshot/LATEST (or snapshot-<requested>) and the tiny snapshot JSON
// directly. This avoids listing every snapshot and fetching every snapshot
// file when the catalog only needs one snapshot. Any failure returns nullopt so
// the caller can fall back to the full catalog listing.
static std::optional<PaimonFastSnapshot>
TryReadPaimonSnapshotMetadata(const std::string &table_path, const std::map<std::string, std::string> &options,
                              const std::optional<int64_t> &requested_snapshot) {
	std::string identifier = "local";
	if (table_path.rfind("s3://", 0) == 0) {
		identifier = "s3";
	} else if (table_path.rfind("oss://", 0) == 0) {
		identifier = "oss";
	}
	auto file_system = paimon::FileSystemFactory::Get(identifier, table_path, options);
	if (!file_system.ok()) {
		return std::nullopt;
	}
	auto fs = std::move(file_system).value();

	int64_t snapshot_id;
	if (requested_snapshot) {
		snapshot_id = *requested_snapshot;
	} else {
		std::string latest;
		auto latest_status = fs->ReadFile(JoinPaimonPath(table_path, "snapshot/LATEST"), &latest);
		if (!latest_status.ok()) {
			return std::nullopt;
		}
		auto parsed = PaimonSnapshotResolver::ParseInteger(TrimPaimonText(std::move(latest)), "snapshot/LATEST");
		if (!parsed.ok()) {
			return std::nullopt;
		}
		snapshot_id = parsed.value();
	}
	if (snapshot_id <= 0) {
		return std::nullopt;
	}
	if (!requested_snapshot) {
		// LATEST is a hint and can lag a commit that already wrote snapshot-N+1.
		// Match SnapshotManager::FindLatest: if the next snapshot exists, fall
		// back to the full listing to find the true maximum.
		auto next_exists =
		    fs->Exists(JoinPaimonPath(table_path, "snapshot/snapshot-" + std::to_string(snapshot_id + 1)));
		if (!next_exists.ok() || next_exists.value()) {
			return std::nullopt;
		}
	}

	std::string snapshot_json;
	auto snapshot_path = JoinPaimonPath(table_path, "snapshot/snapshot-" + std::to_string(snapshot_id));
	auto snapshot_status = fs->ReadFile(snapshot_path, &snapshot_json);
	if (!snapshot_status.ok()) {
		return std::nullopt;
	}
	int64_t parsed_id;
	int64_t schema_id;
	if (!ParsePaimonJsonInteger(snapshot_json, "\"id\"", &parsed_id) || parsed_id != snapshot_id ||
	    !ParsePaimonJsonInteger(snapshot_json, "\"schemaId\"", &schema_id)) {
		return std::nullopt;
	}
	std::optional<int64_t> total_record_count;
	int64_t parsed_total;
	if (ParsePaimonJsonInteger(snapshot_json, "\"totalRecordCount\"", &parsed_total) && parsed_total >= 0) {
		total_record_count = parsed_total;
	}
	return PaimonFastSnapshot {snapshot_id, schema_id, total_record_count};
}

static unique_ptr<FunctionData> PaimonScanBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<string> &names) {
	auto bind_data = make_uniq<PaimonScanBindData>();

	auto path = PaimonTablePath::Parse(input.inputs);
	bind_data->path = path;
	paimon::Identifier table_identifier(path.dbname, path.tablename);

	unordered_map<string, Value> scan_options(input.named_parameters.begin(), input.named_parameters.end());
	std::optional<string> supplied_schema;
	if (auto schema = scan_options.find("schema_json"); schema != scan_options.end()) {
		supplied_schema = schema->second.ToString();
		scan_options.erase(schema->first);
	}
	auto expected_splits = scan_options.find("debug_expected_splits");
	if (expected_splits != scan_options.end()) {
		auto expected_value = expected_splits->second.GetValue<int64_t>();
		if (expected_value < 0) {
			throw InvalidInputException("'debug_expected_splits' must be non-negative");
		}
		bind_data->debug_expected_splits = NumericCast<idx_t>(expected_value);
	}
	auto paimon_options = PaimonCatalog::GetPaimonOptions(context, path.warehouse, scan_options);
	auto paimon_catalog = PaimonCatalog::CreatePaimonCatalog(context, path.warehouse, scan_options);
	auto target = [&]() -> PaimonReadTarget {
		if (supplied_schema) {
			auto schema_result = paimon::CreateDataSchemaFromJson(*supplied_schema);
			if (!schema_result.ok())
				throw IOException(schema_result.status().ToString());
			return PaimonReadTarget {paimon::Identifier(path.dbname, path.tablename),
			                         paimon::Identifier(path.dbname, path.tablename),
			                         paimon::Identifier::kDefaultMainBranch, std::move(schema_result).value()};
		}
		auto target_result = PaimonReadTarget::Load(*paimon_catalog, table_identifier, paimon_options);
		if (!target_result.ok())
			throw IOException(target_result.status().ToString());
		return std::move(target_result).value();
	}();
	auto table_path_result = paimon_catalog->GetTableLocation(target.schema_identifier);
	if (!table_path_result.ok()) {
		throw IOException(table_path_result.status().ToString());
	}
	auto &read = bind_data->bound_read;
	read.table_data_path = std::move(table_path_result).value();

	auto table_schema = target.schema;

	auto data_schema = std::dynamic_pointer_cast<paimon::DataSchema>(table_schema);
	if (!data_schema) {
		throw BinderException("Paimon snapshot binding requires a data-table schema");
	}
	// Snapshot.totalRecordCount is an exact scan count for append-only tables.
	// Primary-key tables can carry deletion state that the field does not
	// account for, so leave them on the manifest-count path.
	const bool append_only = data_schema->PrimaryKeys().empty();
	auto &part_keys = data_schema->PartitionKeys();
	bind_data->part_keys.assign(part_keys.begin(), part_keys.end());

	auto json_schema_result = table_schema->GetJsonSchema();
	if (!json_schema_result.ok()) {
		throw IOException(json_schema_result.status().ToString());
	}
	read.table_schema_json = std::move(json_schema_result).value();
	bind_data->field_names = table_schema->FieldNames();
	bind_data->field_types.reserve(bind_data->field_names.size());
	for (const auto &name : bind_data->field_names) {
		auto field_type = table_schema->GetFieldType(name);
		bind_data->field_types.push_back(field_type.ok() ? field_type.value() : paimon::FieldType::UNKNOWN);
	}

	read.branch = target.branch;
	read.read_schema_id = data_schema->Id();
	read.options = ResolvePaimonOptions(*data_schema, paimon_options, read.branch);
	const auto requested_id = read.options.find("scan.snapshot-id");
	const auto millis = read.options.find("scan.timestamp-millis");
	const auto time_string = read.options.find("scan.timestamp");
	std::optional<int64_t> requested_snapshot;
	std::optional<int64_t> timestamp;
	if (requested_id != read.options.end()) {
		auto parsed = PaimonSnapshotResolver::ParseInteger(requested_id->second, "scan.snapshot-id");
		if (!parsed.ok()) {
			throw BinderException(parsed.status().ToString());
		}
		requested_snapshot = parsed.value();
	}
	if (millis != read.options.end() || (time_string != read.options.end() && !time_string->second.empty())) {
		auto parsed = millis != read.options.end()
		                  ? PaimonSnapshotResolver::ParseInteger(millis->second, "scan.timestamp-millis")
		                  : PaimonSnapshotResolver::ParseTimestamp(time_string->second);
		if (!parsed.ok()) {
			throw BinderException(parsed.status().ToString());
		}
		timestamp = parsed.value();
	}
	// Validate native options/read capability without opening manifests or
	// planning splits. Unsupported empty readers must not become empty success.
	auto scanner = CreatePaimonScanner(read.table_data_path, read.table_schema_json, read.options);
	if (!scanner.ok()) {
		if (!scanner.status().IsNotImplemented() || requested_snapshot || timestamp) {
			throw IOException(scanner.status().ToString());
		}
		read.deferred_error = scanner.status();
	}
	std::optional<PaimonFastSnapshot> fast_snapshot;
	const bool remote_path = IsRemotePaimonPath(read.table_data_path);
	const bool cache_latest =
	    !requested_snapshot && !timestamp && remote_path && read.branch == paimon::Identifier::kDefaultMainBranch;
	const auto cache_key = cache_latest
	                           ? LatestSnapshotCacheKey(read.table_data_path, read.table_schema_json, paimon_options)
	                           : std::string();
	if (cache_latest) {
		fast_snapshot = GetLatestSnapshot(cache_key);
	}
	if (remote_path && !timestamp && read.branch == paimon::Identifier::kDefaultMainBranch) {
		if (!fast_snapshot) {
			const auto checked_at = std::chrono::steady_clock::now();
			fast_snapshot = TryReadPaimonSnapshotMetadata(read.table_data_path, paimon_options, requested_snapshot);
			if (cache_latest && fast_snapshot && fast_snapshot->schema_id == read.read_schema_id) {
				RememberLatestSnapshot(cache_key, *fast_snapshot, checked_at);
			}
		}
	}
	if (fast_snapshot) {
		// For the default latest scan the fast path's schema id must match the
		// supplied/bound schema. An older explicit snapshot may legitimately have
		// an older schema, so only reject a snapshot schema that is newer.
		if (fast_snapshot->schema_id > read.read_schema_id) {
			throw BinderException("Paimon snapshot schema is newer than the bound schema; retry the query");
		}
		if (!requested_snapshot && fast_snapshot->schema_id != read.read_schema_id) {
			fast_snapshot.reset();
		}
	}
	bool snapshot_identity_verified = false;
	if (fast_snapshot) {
		read.snapshot_id = fast_snapshot->snapshot_id;
		if (append_only && remote_path) {
			bind_data->exact_row_count = fast_snapshot->total_record_count;
		}
		snapshot_identity_verified = fast_snapshot->schema_id == read.read_schema_id;
	} else {
		auto snapshots = PaimonSnapshotResolver::ListWithRetry(
		    [&]() { return paimon_catalog->ListSnapshots(target.base_identifier, read.branch); });
		if (!snapshots.ok()) {
			throw IOException(snapshots.status().ToString());
		}
		auto selected =
		    PaimonSnapshotResolver::Resolve(snapshots.value(), requested_snapshot, timestamp, read.read_schema_id);
		if (!selected.ok()) {
			throw BinderException(selected.status().ToString());
		}
		read.snapshot_id = selected.value();
		snapshot_identity_verified = !selected.value();
		if (selected.value()) {
			for (const auto &snapshot : snapshots.value()) {
				if (snapshot.snapshot_id == *selected.value()) {
					snapshot_identity_verified = snapshot.schema_id == read.read_schema_id;
					if (append_only && remote_path && snapshot.total_record_count &&
					    *snapshot.total_record_count >= 0) {
						bind_data->exact_row_count = *snapshot.total_record_count;
					}
					break;
				}
			}
		} else if (append_only && remote_path) {
			bind_data->exact_row_count = 0;
		}
	}
	// Only a caller-supplied schema can skip the second full schema read: it
	// already states the schema this bind must use and the snapshot id pins the
	// scan. Without it, keep the original verification, including its catalog
	// requests, so REST and local bindings retain their observable behavior.
	const bool supplied_schema_verified = supplied_schema.has_value() && snapshot_identity_verified;
	if (!supplied_schema_verified) {
		auto checked_target = PaimonReadTarget::Load(*paimon_catalog, table_identifier, paimon_options);
		auto checked_path = paimon_catalog->GetTableLocation(target.schema_identifier);
		if (!checked_target.ok() || !checked_path.ok()) {
			throw BinderException("Paimon table changed or became unavailable during binding; retry the query");
		}
		auto checked_json = checked_target.value().schema->GetJsonSchema();
		if (checked_target.value().branch != read.branch || !checked_json.ok() ||
		    checked_json.value() != read.table_schema_json || checked_path.value() != read.table_data_path) {
			throw BinderException("Paimon table schema or location changed during binding; retry the query");
		}
	}
	if (read.snapshot_id) {
		read.options["scan.mode"] = "from-snapshot-full";
		read.options["scan.snapshot-id"] = std::to_string(*read.snapshot_id);
		read.options.erase("scan.timestamp-millis");
		read.options.erase("scan.timestamp");
	}

	auto arrow_schema_result = table_schema->GetArrowSchema();
	if (!arrow_schema_result.ok()) {
		throw IOException(arrow_schema_result.status().ToString());
	}
	auto arrow_raw = std::move(arrow_schema_result).value();
	auto release_schema = [](ArrowSchema *schema) {
		if (schema->release) {
			schema->release(schema);
		}
		delete schema;
	};
	std::unique_ptr<ArrowSchema, decltype(release_schema)> arrow_schema(arrow_raw.release(), release_schema);
	if (!arrow_schema) {
		throw IOException("Paimon Arrow schema is empty");
	}

	// return types and cols
	auto &config = DBConfig::GetConfig(context);
	ArrowTableSchema arrow_table;
	ArrowTableFunction::PopulateArrowTableSchema(config, arrow_table, *arrow_schema);

	names = arrow_table.GetNames();
	return_types = arrow_table.GetTypes();

	bind_data->arrow_table = std::move(arrow_table);

	return std::move(bind_data);
}

struct PaimonScanGlobalState : public GlobalTableFunctionState {
	std::vector<std::shared_ptr<paimon::Split>> splits;
	atomic<idx_t> split_index {0};
	string path;
	ArrowTableSchema arrow_table;
	std::shared_ptr<paimon::Predicate> paimon_predicates = nullptr;

	idx_t MaxThreads() const override {
		return splits.size();
	}
};

// Planning re-reads the snapshot, manifest list and manifests from storage on
// every execution: a view expands its table function again for each statement
// and the bind data is not statement-cached. Repeat scans of the same immutable
// snapshot can therefore reuse the splits, which are pure descriptions.
namespace {
constexpr size_t SPLIT_CACHE_MAX_ENTRIES = 64;
constexpr std::chrono::seconds SPLIT_CACHE_TTL(30);

struct SplitCacheEntry {
	std::vector<std::shared_ptr<paimon::Split>> splits;
	std::chrono::steady_clock::time_point stored_at;
};

std::mutex &SplitCacheMutex() {
	static std::mutex mutex;
	return mutex;
}

std::unordered_map<std::string, SplitCacheEntry> &SplitCache() {
	static std::unordered_map<std::string, SplitCacheEntry> cache;
	return cache;
}

void AppendCacheToken(std::string &key, const std::string &value) {
	key.push_back('\0');
	key += std::to_string(value.size());
	key.push_back(':');
	key += value;
}

std::string SplitCacheKey(const PaimonScanBindData &bind) {
	std::string key = bind.ReadPath();
	key.push_back('\0');
	key += bind.ReadBranch();
	key.push_back('\0');
	key += bind.bound_read.snapshot_id ? std::to_string(*bind.bound_read.snapshot_id) : "none";
	key.push_back('\0');
	AppendCacheToken(key, bind.ReadSchema());
	for (const auto &entry : bind.ReadOptions()) {
		AppendCacheToken(key, entry.first);
		AppendCacheToken(key, entry.second);
	}
	AppendCacheToken(key, bind.predicates ? bind.predicates->ToString() : std::string());
	for (const auto &filter : bind.part_filters) {
		for (const auto &entry : filter) {
			AppendCacheToken(key, entry.first);
			AppendCacheToken(key, entry.second);
		}
	}
	return key;
}
} // namespace

static std::vector<std::shared_ptr<paimon::Split>> CreatePaimonScanSplits(const PaimonScanBindData &bind) {
	bind.CheckReadable();
	if (!bind.bound_read.snapshot_id) {
		return {};
	}
	// Splits are pure descriptions of one immutable remote snapshot. Local scans
	// keep planning so snapshot/manifest removal is detected on every read.
	const bool cache_splits = IsRemotePaimonPath(bind.ReadPath());
	const std::string cache_key = cache_splits ? SplitCacheKey(bind) : std::string();
	if (cache_splits) {
		std::lock_guard<std::mutex> guard(SplitCacheMutex());
		auto &cache = SplitCache();
		auto entry = cache.find(cache_key);
		if (entry != cache.end()) {
			auto age = std::chrono::steady_clock::now() - entry->second.stored_at;
			if (age <= SPLIT_CACHE_TTL) {
				return entry->second.splits;
			}
			cache.erase(entry);
		}
	}
	auto plan =
	    CreatePaimonPlan(bind.ReadPath(), bind.ReadSchema(), bind.ReadOptions(), bind.predicates, bind.part_filters);
	if (!plan.ok()) {
		throw IOException(plan.status().ToString());
	}
	if (plan.value()->SnapshotId() != bind.bound_read.snapshot_id) {
		throw IOException("Paimon scan no longer resolves to its bound snapshot");
	}
	auto splits = plan.value()->Splits();
	if (cache_splits) {
		auto now = std::chrono::steady_clock::now();
		std::lock_guard<std::mutex> guard(SplitCacheMutex());
		auto &cache = SplitCache();
		for (auto it = cache.begin(); it != cache.end();) {
			if (now - it->second.stored_at > SPLIT_CACHE_TTL) {
				it = cache.erase(it);
			} else {
				++it;
			}
		}
		if (cache.size() >= SPLIT_CACHE_MAX_ENTRIES) {
			cache.erase(cache.begin());
		}
		cache.emplace(cache_key, SplitCacheEntry {splits, now});
	}
	return splits;
}

struct PaimonScanLocalState : public LocalTableFunctionState {
public:
	shared_ptr<ArrowArrayWrapper> chunk;
	std::vector<int> read_column_ids;

	PaimonScanLocalState(PaimonScanGlobalState &gstate, const PaimonScanBindData &bind_data,
	                     vector<column_t> column_ids)
	    : global_state(gstate), bind_data(bind_data) {
		read_column_ids.reserve(column_ids.size());
		read_field_names.reserve(column_ids.size());
		auto column_count = bind_data.arrow_table.GetColumns().size();
		for (auto column_id : column_ids) {
			if (IsRowIdColumnId(column_id)) {
				throw InvalidInputException("Paimon tables do not support selecting rowid");
			}
			if (column_id >= column_count) {
				throw InvalidInputException("Invalid projected column id %llu for paimon scan",
				                            NumericCast<unsigned long long>(column_id));
			}
			read_column_ids.push_back(NumericCast<int>(column_id));
			read_field_names.push_back(bind_data.field_names[column_id]);
		}

		NextSplit();
	}

	~PaimonScanLocalState() override {
		ReleaseCurrentBatch();
	}

	paimon::BatchReader::ReadBatch NextBatch() {
		while (!exhausted) {
			auto batch_result = batch_reader->NextBatch();
			if (!batch_result.ok()) {
				throw IOException(batch_result.status().ToString());
			}
			auto batch = std::move(batch_result).value();
			ReleaseCurrentBatch();

			// current split exhausted, try to grab the next one
			if (paimon::BatchReader::IsEofBatch(batch)) {
				// no more splits
				if (!NextSplit()) {
					return paimon::BatchReader::MakeEofBatch();
				}

				continue;
			}

			return batch;
		}

		return paimon::BatchReader::MakeEofBatch();
	}

private:
	unique_ptr<paimon::BatchReader> batch_reader;
	std::vector<std::string> read_field_names;
	bool exhausted = false;
	PaimonScanGlobalState &global_state;
	const PaimonScanBindData &bind_data;

	//! Release the current batch's arrow data. Must be called before
	//! overwriting arrow_array with a new batch (to avoid leaking the
	//! old one) and in the destructor (before batch_reader is destroyed,
	//! since the release callback may depend on paimon resources).
	void ReleaseCurrentBatch() {
		if (chunk && chunk->arrow_array.release) {
			chunk->arrow_array.release(&chunk->arrow_array);
			chunk->arrow_array.release = nullptr;
		}
	}

	bool NextSplit() {
		// grab the next split from global state and create a new batch_reader
		auto idx = global_state.split_index.fetch_add(1);

		// no more splits are available
		if (idx >= global_state.splits.size()) {
			exhausted = true;
			return false;
		}

		paimon::ReadContextBuilder read_context_builder(global_state.path);
		auto read_context_result = read_context_builder.WithBranch(bind_data.ReadBranch())
		                               .WithCache(GetPaimonScanCache())
		                               .SetOptions(bind_data.ReadOptions())
		                               .SetTableSchema(bind_data.ReadSchema())
		                               .SetReadFieldNames(read_field_names)
		                               .SetPredicate(global_state.paimon_predicates)
		                               .EnablePredicateFilter(false)
		                               .Finish();
		if (!read_context_result.ok()) {
			throw IOException(read_context_result.status().ToString());
		}
		auto read_context = std::move(read_context_result).value();

		auto table_read_result = paimon::TableRead::Create(std::move(read_context));
		if (!table_read_result.ok()) {
			throw IOException(table_read_result.status().ToString());
		}
		auto table_read = std::move(table_read_result).value();

		auto batch_reader_result = table_read->CreateReader(global_state.splits[idx]);
		if (!batch_reader_result.ok()) {
			throw IOException(batch_reader_result.status().ToString());
		}
		batch_reader.reset(std::move(batch_reader_result).value().release());

		return true;
	}
};

static unique_ptr<GlobalTableFunctionState> PaimonScanInitGlobal(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	auto &bind = input.bind_data->Cast<PaimonScanBindData>();
	auto state = make_uniq<PaimonScanGlobalState>();

	// Remap predicates from table schema to read schema.
	// The original predicate tree was constructed against the full table schema,
	// but DuckDB may have already pruned columns via projection pushdown,
	// resulting in a narrower read schema. We need to remap the column indices
	// in the predicate tree to match the read schema so that paimon-cpp can
	// correctly apply predicate pushdown on the projected columns.
	if (bind.predicates != nullptr) {
		auto &col_names = const_cast<ArrowTableSchema &>(bind.arrow_table).GetNames();
		std::map<std::string, int32_t> column_ids_mapping;
		for (idx_t i = 0; i < input.column_ids.size(); i++) {
			column_ids_mapping.emplace(col_names[input.column_ids[i]], i);
		}

		auto pred_res = paimon::PredicateUtils::CreatePickedFieldFilter(bind.predicates, column_ids_mapping);
		if (!pred_res.ok()) {
			throw IOException(pred_res.status().ToString());
		}

		state->paimon_predicates = pred_res.value();
	}

	state->splits = CreatePaimonScanSplits(bind);
	if (bind.debug_expected_splits.has_value() && state->splits.size() != bind.debug_expected_splits.value()) {
		throw InvalidInputException("Paimon scan planned %llu split(s), expected %llu",
		                            NumericCast<unsigned long long>(state->splits.size()),
		                            NumericCast<unsigned long long>(bind.debug_expected_splits.value()));
	}
	state->path = bind.ReadPath();
	state->arrow_table = bind.arrow_table;

	return std::move(state);
}

static vector<PartitionStatistics> PaimonGetPartitionStats(ClientContext &, GetPartitionStatsInput &input) {
	vector<PartitionStatistics> result;
	auto &bind = input.bind_data->Cast<PaimonScanBindData>();
	bind.CheckReadable();

	// The current filter pushdown path keeps DuckDB residual filters for correctness.
	// Only expose exact counts for unfiltered scans, where DuckDB can safely replace
	// COUNT(*) with a constant.
	if (bind.predicates != nullptr || !bind.part_filters.empty()) {
		return result;
	}

	// A remote bound snapshot already carries its exact row count. COUNT(*) is
	// unfiltered here, so this is the same number the manifest planner would
	// count, without reading any manifests. Local scans keep planning so a
	// removed snapshot or manifest is reported.
	if (bind.exact_row_count.has_value()) {
		PartitionStatistics stats;
		stats.count = NumericCast<idx_t>(*bind.exact_row_count);
		stats.count_type = CountType::COUNT_EXACT;
		result.push_back(std::move(stats));
		return result;
	}

	// Planning validates the retained identity: failures must not be swallowed
	// as optional statistics failures (or cause a later scan of another version).
	auto splits = CreatePaimonScanSplits(bind);
	if (!bind.bound_read.snapshot_id) {
		PartitionStatistics stats;
		stats.count = 0;
		stats.count_type = CountType::COUNT_EXACT;
		result.push_back(std::move(stats));
		return result;
	}

	paimon::ReadContextBuilder read_context_builder(bind.ReadPath());
	auto read_context_result = read_context_builder.WithBranch(bind.ReadBranch())
	                               .SetOptions(bind.ReadOptions())
	                               .SetTableSchema(bind.ReadSchema())
	                               .Finish();
	if (!read_context_result.ok()) {
		return result;
	}
	auto read_context = std::move(read_context_result).value();

	auto table_read_result = paimon::TableRead::Create(std::move(read_context));
	if (!table_read_result.ok()) {
		return result;
	}
	auto table_read = std::move(table_read_result).value();

	auto count_reader_result = table_read->CreateCountReader(splits);
	if (!count_reader_result.ok()) {
		return result;
	}
	auto count_reader = std::move(count_reader_result).value();

	auto count_result = count_reader->CountRows();
	if (!count_result.ok()) {
		return result;
	}
	auto row_count = std::move(count_result).value();
	if (row_count < 0) {
		return result;
	}

	PartitionStatistics stats;
	stats.count = NumericCast<idx_t>(row_count);
	stats.count_type = CountType::COUNT_EXACT;
	result.push_back(std::move(stats));
	return result;
}

static unique_ptr<LocalTableFunctionState> PaimonScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                               GlobalTableFunctionState *gstate) {
	auto &global_state = gstate->Cast<PaimonScanGlobalState>();
	auto &bind = input.bind_data->Cast<PaimonScanBindData>();
	auto local_state = make_uniq<PaimonScanLocalState>(global_state, bind, input.column_ids);

	return std::move(local_state);
}

static void PaimonScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global_state = input.global_state->Cast<PaimonScanGlobalState>();
	auto &local_state = input.local_state->Cast<PaimonScanLocalState>();
	auto current_chunk = make_shared_ptr<ArrowArrayWrapper>();

	auto batch = local_state.NextBatch();
	if (paimon::BatchReader::IsEofBatch(batch)) {
		return;
	}

	auto &[c_array, c_schema] = batch;
	if (c_schema && c_schema->release) {
		c_schema->release(c_schema.get());
	}

	current_chunk->arrow_array = *c_array;
	c_array->release = nullptr;
	local_state.chunk = current_chunk;

	auto output_size = MinValue<idx_t>(STANDARD_VECTOR_SIZE, NumericCast<idx_t>(c_array->length));
	output.SetCardinality(output_size);

	auto &arrow_types = global_state.arrow_table.GetColumns();

	for (idx_t col_idx = 0; col_idx < output.ColumnCount(); col_idx++) {
		// the first column is ignored
		auto &child_array = *c_array->children[col_idx + 1];
		auto &arrow_type = *arrow_types.at(local_state.read_column_ids[col_idx]);

		ArrowArrayScanState array_state(context);
		array_state.owned_data = current_chunk;

		ArrowToDuckDBConversion::SetValidityMask(output.data[col_idx], child_array, 0, output_size,
		                                         current_chunk->arrow_array.offset, -1);
		ArrowToDuckDBConversion::ColumnArrowToDuckDB(output.data[col_idx], child_array, 0, array_state, output_size,
		                                             arrow_type);
	}

	output.Verify();
	return;
}

static InsertionOrderPreservingMap<string> PaimonScanToString(TableFunctionToStringInput &input) {
	InsertionOrderPreservingMap<string> result;
	if (input.bind_data) {
		auto &bind = input.bind_data->Cast<PaimonScanBindData>();
		auto &read = bind.bound_read;
		result["Bound Snapshot"] = read.deferred_error
		                               ? "unreadable"
		                               : (read.snapshot_id ? std::to_string(*read.snapshot_id) : "empty-at-bind");
		result["Read Schema"] = std::to_string(read.read_schema_id);
	}
	return result;
}

static void AddPaimonScanThreePartFunction(CreateTableFunctionInfo &info) {
	auto fun = TableFunction("paimon_scan", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                         PaimonScan, PaimonScanBind, PaimonScanInitGlobal);
	fun.named_parameters["manifest_format"] = LogicalType::VARCHAR; // deprecated: auto-detected from table schema
	fun.named_parameters["file_format"] = LogicalType::VARCHAR;     // deprecated: auto-detected from table schema
	fun.named_parameters["snapshot_from_id"] = LogicalType::BIGINT;
	fun.named_parameters["snapshot_from_timestamp"] = LogicalType::TIMESTAMP;
	fun.named_parameters["schema_json"] = LogicalType::VARCHAR;
	// Debug-only test hook, not part of the public paimon_scan API.
	fun.named_parameters["debug_expected_splits"] = LogicalType::BIGINT;
	fun.init_local = PaimonScanInitLocal;
	fun.projection_pushdown = true;
	fun.pushdown_complex_filter = PaimonPushdownFilter;
	fun.get_partition_stats = PaimonGetPartitionStats;
	fun.to_string = PaimonScanToString;
	info.functions.AddFunction(fun);

	FunctionDescription desc;
	desc.parameter_types = fun.arguments;
	desc.parameter_names = {"warehouse", "database", "table"};
	desc.description = "Read a Paimon table, optionally at a historical snapshot using either snapshot_from_id or "
	                   "snapshot_from_timestamp, but not both. manifest_format and file_format are deprecated; "
	                   "formats are detected from the table schema. debug_expected_splits is for testing only.";
	desc.examples = {"SELECT * FROM paimon_scan('./data', 'testdb', 'testtbl');"};
	desc.categories = {"paimon"};
	info.descriptions.push_back(std::move(desc));
}

static void AddPaimonScanFullPathFunction(CreateTableFunctionInfo &info) {
	auto fun_fullpath =
	    TableFunction("paimon_scan", {LogicalType::VARCHAR}, PaimonScan, PaimonScanBind, PaimonScanInitGlobal);
	fun_fullpath.named_parameters["manifest_format"] = LogicalType::VARCHAR; // deprecated
	fun_fullpath.named_parameters["file_format"] = LogicalType::VARCHAR;     // deprecated
	fun_fullpath.named_parameters["snapshot_from_id"] = LogicalType::BIGINT;
	fun_fullpath.named_parameters["snapshot_from_timestamp"] = LogicalType::TIMESTAMP;
	fun_fullpath.named_parameters["schema_json"] = LogicalType::VARCHAR;
	// Debug-only test hook, not part of the public paimon_scan API.
	fun_fullpath.named_parameters["debug_expected_splits"] = LogicalType::BIGINT;
	fun_fullpath.init_local = PaimonScanInitLocal;
	fun_fullpath.projection_pushdown = true;
	fun_fullpath.pushdown_complex_filter = PaimonPushdownFilter;
	fun_fullpath.get_partition_stats = PaimonGetPartitionStats;
	fun_fullpath.to_string = PaimonScanToString;
	info.functions.AddFunction(fun_fullpath);

	FunctionDescription desc_fullpath;
	desc_fullpath.parameter_types = fun_fullpath.arguments;
	desc_fullpath.parameter_names = {"table_path"};
	desc_fullpath.description =
	    "Read a Paimon table, optionally at a historical snapshot using either snapshot_from_id or "
	    "snapshot_from_timestamp, but not both. manifest_format and file_format are deprecated; "
	    "formats are detected from the table schema. debug_expected_splits is for testing only.";
	desc_fullpath.examples = {"SELECT * FROM paimon_scan('./data/testdb.db/testtbl');",
	                          "SELECT * FROM paimon_scan('./data/testdb.db/testtbl', snapshot_from_id=2);"};
	desc_fullpath.categories = {"paimon"};
	info.descriptions.push_back(std::move(desc_fullpath));
}

CreateTableFunctionInfo PaimonFunctions::GetPaimonScanFunction() {
	CreateTableFunctionInfo info(TableFunctionSet("paimon_scan"));
	info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	AddPaimonScanThreePartFunction(info);
	AddPaimonScanFullPathFunction(info);
	return info;
}

} // namespace duckdb
