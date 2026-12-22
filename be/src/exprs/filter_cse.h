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

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/column/column.h"
#include "core/custom_allocator.h"
#include "exprs/vexpr_fwd.h"

namespace doris {
class Block;
struct FilterCsePlan;

// A batch lives only while a group of conjuncts reads one unchanged block. The prepared
// plan is immutable. Neither the plan nor the results are stored on shared VExpr nodes.
class FilterCse {
public:
    using VirtualColumns = std::vector<std::pair<uint32_t, ColumnPtr>>;

    // Call after cloning and pruning the predicate group, before evaluating its first block.
    static void prepare(const VExprContextSPtrs& ctxs);

    static Status execute(const VExprContextSPtrs& ctxs, const Block* block, size_t rows,
                          bool accept_null, IColumn::Filter& filter, bool* can_filter_all,
                          VirtualColumns* virtual_columns = nullptr);

    struct Entry {
        bool lookup(const IColumn::Selector* selector, size_t count, ColumnPtr& result) const;
        void store(const IColumn::Selector* selector, const ColumnPtr& column, size_t rows);

        ColumnPtr full;
        // Short-circuit evaluation reuses selector buffers. Keep the ordered indices.
        struct Subset {
            DorisVector<IColumn::ColumnIndex> indices;
            ColumnPtr column;
        };
        std::vector<Subset> subsets;
        size_t subset_rows = 0;
    };

    Entry* find(const VExpr* expr, const Block* block, const IColumn::Selector* selector,
                size_t count);
    size_t rows() const { return _rows; }

private:
    FilterCse(const FilterCsePlan& plan, const Block* block, size_t rows);

    const FilterCsePlan& _plan;
    const Block* _block;
    size_t _rows;
    std::vector<Entry> _entries;
};

} // namespace doris
