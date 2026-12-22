// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exprs/filter_cse.h"

#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/Types_types.h>

#include <algorithm>
#include <array>
#include <compare>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>

#include "common/logging.h"
#include "core/assert_cast.h"
#include "core/data_type/primitive_type.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "util/defer_op.h"

namespace doris {

struct FilterCsePlan {
    std::unordered_map<const VExpr*, size_t> entries;
    std::vector<std::pair<uint32_t, size_t>> virtual_slots;
    size_t size = 0;
};

namespace {

// Opt in only row-local builtins whose result is fully described by the typed inputs.
// In particular, is_deterministic() alone does not exclude UDFs or context-dependent functions.
constexpr std::array<std::string_view, 7> CSE_FUNCTIONS = {"lower", "upper",  "trim",  "ltrim",
                                                           "rtrim", "concat", "ifnull"};

bool can_visit(const VExpr& expr) {
    return expr.node_type() != TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR &&
           expr.node_type() != TExprNodeType::LAMBDA_FUNCTION_EXPR;
}

// Avoid allocating any keys or plans for simple filters. A repeated virtual slot
// also qualifies, even though its definition is not in children().
bool may_repeat(const VExpr& expr, uint32_t& seen) {
    if (!can_visit(expr)) {
        return false;
    }
    if (expr.is_virtual_slot_ref()) {
        const auto& slot = assert_cast<const VirtualSlotRef&>(expr);
        auto definition = slot.get_virtual_column_expr();
        return definition && may_repeat(*definition, seen);
    }
    if (expr.node_type() == TExprNodeType::FUNCTION_CALL) {
        const auto* it = std::ranges::find(CSE_FUNCTIONS, expr.fn().name.function_name);
        if (it != CSE_FUNCTIONS.end()) {
            const auto bit = 1U << (it - CSE_FUNCTIONS.begin());
            if ((seen & bit) != 0) {
                return true;
            }
            seen |= bit;
        }
    }
    return std::ranges::any_of(expr.children(),
                               [&](const auto& child) { return may_repeat(*child, seen); });
}

struct ExpressionKey {
    explicit ExpressionKey(const VExpr& expr)
            : node(expr.node_type()),
              opcode(expr.op()),
              type(expr.data_type()->get_primitive_type()),
              nullable(expr.is_nullable()) {}

    TExprNodeType::type node;
    TExprOpcode::type opcode;
    PrimitiveType type;
    bool nullable;
    int slot = -1;
    int column = -1;
    std::string value; // Function name or exact string literal bytes.
    std::vector<size_t> inputs;

    auto operator<=>(const ExpressionKey&) const = default;
};

struct ExpressionGroup {
    std::vector<const VExpr*> occurrences;
    size_t uses = 0;
};

class FilterCseBuilder {
public:
    void add(const VExpr& root) { ++_groups[visit(root)].uses; }

    std::shared_ptr<const FilterCsePlan> finish() {
        std::shared_ptr<FilterCsePlan> plan;
        for (const auto& group : _groups) {
            if (group.uses < 2 || group.occurrences.empty()) {
                continue;
            }
            if (!plan) {
                plan = std::make_shared<FilterCsePlan>();
            }
            auto id = plan->size++;
            for (const auto* expr : group.occurrences) {
                plan->entries.emplace(expr, id);
            }
            const auto* first = group.occurrences.front();
            if (first->is_virtual_slot_ref()) {
                plan->virtual_slots.emplace_back(
                        assert_cast<const VirtualSlotRef*>(first)->column_id(), id);
            }
        }
        return plan;
    }

private:
    // Zero denotes an unsupported subtree. Its independent children can still be reused.
    size_t visit(const VExpr& expr) {
        if (!can_visit(expr)) {
            return 0;
        }
        ExpressionKey key(expr);
        bool eligible = is_string_type(key.type);
        bool candidate = false;
        if (expr.is_slot_ref()) {
            const auto& slot = assert_cast<const VSlotRef&>(expr);
            key.slot = slot.slot_id();
            key.column = slot.column_id();
        } else if (expr.is_virtual_slot_ref()) {
            const auto& slot = assert_cast<const VirtualSlotRef&>(expr);
            const auto definition = slot.get_virtual_column_expr();
            if (!definition) {
                return 0;
            }
            key.slot = slot.slot_id();
            key.column = slot.column_id();
            key.inputs.push_back(visit(*definition));
            eligible &= key.inputs.back() != 0;
            candidate = true;
        } else if (expr.node_type() == TExprNodeType::STRING_LITERAL && expr.is_literal()) {
            const auto& literal = assert_cast<const VLiteral&>(expr).get_column_ptr();
            key.value = literal->get_data_at(0).to_string();
        } else {
            const auto& fn = expr.fn();
            eligible =
                    eligible && expr.node_type() == TExprNodeType::FUNCTION_CALL &&
                    fn.binary_type == TFunctionBinaryType::BUILTIN &&
                    std::ranges::find(CSE_FUNCTIONS, fn.name.function_name) != CSE_FUNCTIONS.end();
            for (const auto& child : expr.children()) {
                key.inputs.push_back(visit(*child));
                eligible &= key.inputs.back() != 0;
            }
            if (eligible && expr.is_deterministic()) {
                key.value = fn.name.function_name;
                candidate = !expr.is_constant();
            } else {
                eligible = false;
            }
        }

        // Count a child's use once per distinct eligible parent, not once per copy
        // of that parent. Repeated trim(lower(s)) needs just the outer result.
        if (eligible) {
            auto [it, inserted] = _keys.try_emplace(std::move(key), _groups.size());
            if (inserted) {
                _groups.emplace_back();
                count_inputs(it->first);
            }
            const auto id = it->second;
            if (candidate) {
                _groups[id].occurrences.push_back(&expr);
            }
            return id;
        }
        count_inputs(key);
        return 0;
    }

    void count_inputs(const ExpressionKey& key) {
        for (auto input : key.inputs) {
            ++_groups[input].uses;
        }
    }

    std::map<ExpressionKey, size_t> _keys;
    std::vector<ExpressionGroup> _groups {1};
};

} // namespace

void FilterCse::prepare(const VExprContextSPtrs& ctxs) {
    uint32_t seen = 0;
    auto visit = [](const auto& root) { return !root->is_topn_filter() && !root->is_rf_wrapper(); };
    if (!std::ranges::any_of(ctxs, [&](const auto& ctx) {
            auto root = ctx->root();
            return visit(root) && may_repeat(*root, seen);
        })) {
        return;
    }
    FilterCseBuilder builder;
    for (const auto& ctx : ctxs) {
        auto root = ctx->root();
        if (visit(root)) {
            builder.add(*root);
        }
    }
    auto plan = builder.finish();
    for (const auto& ctx : ctxs) {
        ctx->_filter_cse_plan = plan;
    }
}

FilterCse::FilterCse(const FilterCsePlan& plan, const Block* block, size_t rows)
        : _plan(plan), _block(block), _rows(rows), _entries(plan.size) {}

Status FilterCse::execute(const VExprContextSPtrs& ctxs, const Block* block, size_t rows,
                          bool accept_null, IColumn::Filter& filter, bool* can_filter_all,
                          VirtualColumns* virtual_columns) {
    DCHECK_EQ(filter.size(), rows);
    *can_filter_all = false;
    auto* __restrict data = filter.data();
    if (ctxs.empty() || !ctxs.front()->_filter_cse_plan) {
        for (const auto& ctx : ctxs) {
            RETURN_IF_ERROR(ctx->execute_filter(block, data, rows, accept_null, can_filter_all));
            if (*can_filter_all) {
                break;
            }
        }
        return Status::OK();
    }

    FilterCse batch(*ctxs.front()->_filter_cse_plan, block, rows);
    for (const auto& ctx : ctxs) {
        DCHECK_EQ(ctx->_filter_cse_plan.get(), &batch._plan);
        DCHECK_EQ(ctx->_filter_cse, nullptr);
        ctx->_filter_cse = &batch;
        Defer reset {[&] { ctx->_filter_cse = nullptr; }};
        RETURN_IF_ERROR(ctx->execute_filter(block, data, rows, accept_null, can_filter_all));
        if (*can_filter_all) {
            return Status::OK();
        }
    }

    // Scan will compact these columns with the same mask as the other materialized
    // columns. A selector result must never replace a whole virtual column.
    if (virtual_columns) {
        for (auto [column, id] : batch._plan.virtual_slots) {
            if (auto& full = batch._entries[id].full) {
                virtual_columns->emplace_back(column, std::move(full));
            }
        }
    }
    return Status::OK();
}

FilterCse::Entry* FilterCse::find(const VExpr* expr, const Block* block,
                                  const IColumn::Selector* selector, size_t count) {
    if (block != _block || (!selector && count != _rows)) {
        return nullptr;
    }
    auto it = _plan.entries.find(expr);
    return it == _plan.entries.end() ? nullptr : &_entries[it->second];
}

bool FilterCse::Entry::lookup(const IColumn::Selector* selector, size_t count,
                              ColumnPtr& result) const {
    if (full) {
        result = VExpr::filter_column_with_selector(full, selector, count);
        return true;
    }
    if (selector) {
        for (const auto& subset : subsets) {
            if (std::ranges::equal(subset.indices, *selector)) {
                result = subset.column;
                return true;
            }
        }
    }
    return false;
}

void FilterCse::Entry::store(const IColumn::Selector* selector, const ColumnPtr& column,
                             size_t rows) {
    if (!selector) {
        subsets.clear();
        full = column;
    } else if (subset_rows + selector->size() <= rows) {
        // Bound retained subsets to one batch of rows per expression.
        subsets.push_back({{selector->begin(), selector->end()}, column});
        subset_rows += selector->size();
    }
}

} // namespace doris
