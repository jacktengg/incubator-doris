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
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"

namespace doris::filter_cse_test {

static Block input(const std::string& prefix) {
    Block block;
    for (const auto& name : {"a", "b"}) {
        auto column = ColumnString::create();
        for (int i = 0; i < 4; ++i) {
            auto value = prefix + name + std::to_string(i);
            column->insert_data(value.data(), value.size());
        }
        block.insert({std::move(column), std::make_shared<DataTypeString>(), name});
    }
    return block;
}

static VExprSPtr slot(int id = 0) {
    return VSlotRef::create_shared(id, id, id, std::make_shared<DataTypeString>(), "name");
}

// The input strings are already lower-case and trimmed. Count actual evaluations at
// the implementation boundary, independently of cache hits or expression IDs.
class CountedString final : public VExpr {
public:
    CountedString(std::string name, VExprSPtr child, int& calls, bool deterministic = true)
            : VExpr(std::make_shared<DataTypeString>(), TExprNodeType::FUNCTION_CALL),
              _calls(calls),
              _deterministic(deterministic) {
        _fn.name.function_name = std::move(name);
        _fn.binary_type = TFunctionBinaryType::BUILTIN;
        add_child(child);
    }

    const std::string& expr_name() const override { return _fn.name.function_name; }
    bool is_deterministic() const override { return _deterministic && VExpr::is_deterministic(); }

    Status execute_column_impl(VExprContext* ctx, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result) const override {
        ++_calls;
        return get_child(0)->execute_column(ctx, block, selector, count, result);
    }

private:
    int& _calls;
    bool _deterministic;
};

class Predicate final : public VExpr {
public:
    explicit Predicate(VExprSPtrs inputs)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::BINARY_PRED) {
        set_children(std::move(inputs));
    }

    const std::string& expr_name() const override { return _fn.name.function_name; }

    Status execute_column_impl(VExprContext* ctx, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result) const override {
        for (const auto& child : children()) {
            ColumnPtr value;
            RETURN_IF_ERROR(child->execute_column(ctx, block, selector, count, value));
            values.push_back(value->get_data_at(0).to_string());
        }
        if (fail) {
            return Status::InternalError("filter test failure");
        }
        result = ColumnUInt8::create(count, keep);
        return Status::OK();
    }

    bool fail = false;
    bool keep = true;
    mutable std::vector<std::string> values;
};

static Status evaluate(const VExprContextSPtrs& contexts, const Block& block) {
    IColumn::Filter filter(block.rows(), 1);
    bool all = false;
    return VExprContext::execute_conjuncts(contexts, nullptr, false, &block, &filter, &all);
}

TEST(FilterCseTest, AcrossConjunctsAndBlocks) {
    int lower = 0;
    int trim = 0;
    auto make_expr = [&] {
        auto arg = std::make_shared<CountedString>("lower", slot(), lower);
        return std::make_shared<CountedString>("trim", arg, trim);
    };
    auto first = std::make_shared<Predicate>(VExprSPtrs {make_expr(), make_expr()});
    auto second = std::make_shared<Predicate>(VExprSPtrs {make_expr()});
    VExprContextSPtrs contexts {VExprContext::create_shared(first),
                                VExprContext::create_shared(second)};
    FilterCse::prepare(contexts);
    auto block = input("x");
    ASSERT_TRUE(evaluate(contexts, block).ok());
    EXPECT_EQ(lower, 1);
    EXPECT_EQ(trim, 1);
    EXPECT_EQ(second->values.back(), "xa0");

    block = input("y");
    ASSERT_TRUE(evaluate(contexts, block).ok());
    EXPECT_EQ(lower, 2);
    EXPECT_EQ(trim, 2);
    EXPECT_EQ(second->values.back(), "ya0");
}

TEST(FilterCseTest, ErrorAndShortCircuit) {
    int calls = 0;
    auto make_expr = [&] { return std::make_shared<CountedString>("lower", slot(), calls); };
    auto first = std::make_shared<Predicate>(VExprSPtrs {make_expr(), make_expr()});
    auto second = std::make_shared<Predicate>(VExprSPtrs {make_expr()});
    VExprContextSPtrs contexts {VExprContext::create_shared(first),
                                VExprContext::create_shared(second)};
    FilterCse::prepare(contexts);
    auto block = input("x");
    first->fail = true;
    EXPECT_FALSE(evaluate(contexts, block).ok());
    first->fail = false;
    first->keep = false;
    ASSERT_TRUE(evaluate(contexts, block).ok());
    EXPECT_EQ(calls, 2);
    EXPECT_TRUE(second->values.empty());
}

TEST(FilterCseTest, DistinctSlotsAndVolatileChildren) {
    int calls = 0;
    auto make_expr = [&](int id, bool deterministic) {
        auto arg = std::make_shared<CountedString>("lower", slot(id), calls, deterministic);
        return std::make_shared<CountedString>("trim", arg, calls);
    };
    auto pred = std::make_shared<Predicate>(VExprSPtrs {make_expr(0, true), make_expr(1, true),
                                                        make_expr(0, false), make_expr(0, false)});
    VExprContextSPtrs contexts {VExprContext::create_shared(pred)};
    FilterCse::prepare(contexts);
    ASSERT_TRUE(evaluate(contexts, input("")).ok());
    EXPECT_EQ(calls, 8);
    EXPECT_EQ(pred->values, (std::vector<std::string> {"a0", "b0", "a0", "a0"}));
}

TEST(FilterCseTest, SelectorContentsOrderAndMultiplicity) {
    auto block = input("");
    auto column = block.get_by_position(0).column;
    FilterCse::Entry entry;
    Selector selector;
    selector.push_back(2);
    selector.push_back(0);
    ColumnPtr result;
    entry.store(&selector, VExpr::filter_column_with_selector(column, &selector, 2), 4);
    std::swap(selector[0], selector[1]);
    EXPECT_FALSE(entry.lookup(&selector, 2, result));
    EXPECT_FALSE(entry.lookup(nullptr, 4, result));
    Selector same;
    same.push_back(2);
    same.push_back(0);
    ASSERT_TRUE(entry.lookup(&same, 2, result));
    EXPECT_EQ(result->get_data_at(0).to_string(), "a2");
    EXPECT_EQ(result->get_data_at(1).to_string(), "a0");
    selector[1] = 0;
    EXPECT_FALSE(entry.lookup(&selector, 2, result));
    entry.store(nullptr, column, 4);
    ASSERT_TRUE(entry.lookup(&selector, 2, result));
    EXPECT_EQ(result->get_data_at(0).to_string(), "a0");
    EXPECT_EQ(result->get_data_at(1).to_string(), "a0");
}

} // namespace doris::filter_cse_test
