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

#include <streamvbyte.h>

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "common/cast_set.h"
#include "core/data_type/data_type.h"

namespace doris {

inline size_t encode_streamvbyte(const void* src, size_t mem_size, uint8_t* out) {
    const auto* words = static_cast<const uint32_t*>(src);
    const auto count = cast_set<uint32_t>(upper_int32(mem_size));
    // Only complete words can be read directly. For 257 bytes the 65th word has one valid byte.
    if (mem_size % sizeof(uint32_t) == 0) {
        return streamvbyte_encode(words, count, out);
    }

    // Each control byte describes four words. Zero-pad the last group without writing to src.
    constexpr uint32_t words_per_group = 4;
    uint32_t tail[words_per_group] = {};
    const size_t tail_bytes = mem_size % sizeof(tail);
    memcpy(tail, static_cast<const uint8_t*>(src) + (mem_size - tail_bytes), tail_bytes);

    // All controls precede all data. Start one byte later so only the controls need to move:
    // [gap][prefix controls][prefix data] -> [prefix controls][tail control][prefix data][tail data].
    const uint32_t prefix_groups = (count - 1) / words_per_group;
    const uint32_t prefix_words = prefix_groups * words_per_group;
    const size_t prefix_size = streamvbyte_encode(words, prefix_words, out + 1);
    uint8_t encoded_tail[1 + sizeof(tail) + STREAMVBYTE_PADDING];
    const size_t tail_size = streamvbyte_encode(tail, count - prefix_words, encoded_tail);
    memmove(out, out + 1, prefix_groups);
    out[prefix_groups] = encoded_tail[0];
    memcpy(out + 1 + prefix_size, encoded_tail + 1, tail_size - 1);
    return prefix_size + tail_size;
}

} // namespace doris
