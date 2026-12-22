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

suite("test_filter_cse") {
    sql "DROP TABLE IF EXISTS filter_cse_names"
    sql """
        CREATE TABLE filter_cse_names (id BIGINT, company_name STRING NULL)
        DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1")
    """
    sql """
        INSERT INTO filter_cse_names VALUES
            (1, '  NO MATCH  '), (2, ' ALPHA '), (3, '  Beta'), (4, NULL),
            (5, ' 公司Gamma '), (6, ''), (7, ' alpha beta '), (8, '其他')
    """
    def tokens = """trim(lower(company_name)) REGEXP '^alpha'
                    OR trim(lower(company_name)) REGEXP 'beta\$'
                    OR trim(lower(company_name)) REGEXP '公司gamma'"""
    order_qt_scan """SELECT /*+ SET_VAR(experimental_enable_virtual_slot_for_cse=false) */
                     id FROM filter_cse_names WHERE ${tokens}"""
    order_qt_virtual """SELECT /*+ SET_VAR(experimental_enable_virtual_slot_for_cse=true) */
                        id FROM filter_cse_names WHERE ${tokens}"""
    order_qt_virtual_output """
        SELECT /*+ SET_VAR(experimental_enable_virtual_slot_for_cse=true) */
               id, trim(lower(company_name)) FROM filter_cse_names
        WHERE id >= 3 AND (${tokens}) ORDER BY id LIMIT 2
    """
    order_qt_filter """
        SELECT id FROM (SELECT * FROM filter_cse_names ORDER BY id LIMIT 6) t
        WHERE (${tokens}) AND trim(lower(company_name)) NOT REGEXP 'beta'
    """
    order_qt_join """
        SELECT l.id, r.id FROM filter_cse_names l
        LEFT JOIN filter_cse_names r ON l.id + 1 = r.id
        WHERE trim(lower(concat(l.company_name, ifnull(r.company_name, '')))) REGEXP 'alpha'
           OR trim(lower(concat(l.company_name, ifnull(r.company_name, '')))) REGEXP '其他'
    """
    order_qt_distinct_slots """
        SELECT l.id, r.id FROM filter_cse_names l
        LEFT JOIN filter_cse_names r ON l.id + 1 = r.id
        WHERE trim(lower(l.company_name)) REGEXP 'alpha'
           OR trim(lower(r.company_name)) REGEXP 'beta'
    """
    order_qt_selectors """
        SELECT /*+ SET_VAR(short_circuit_evaluation=true) */ id FROM filter_cse_names
        WHERE IF(id % 2 = 0, trim(lower(company_name)), '') REGEXP 'alpha'
           OR IF(id % 2 = 1, trim(lower(company_name)), '') REGEXP 'beta'
           OR trim(lower(company_name)) IS NULL
    """
    sql """
        INSERT INTO filter_cse_names
        SELECT number + 10, concat(' A', cast(number % 7 AS STRING), ' ')
        FROM numbers("number" = "20003")
    """
    order_qt_blocks """
        SELECT /*+ SET_VAR(experimental_enable_virtual_slot_for_cse=true) */
               count(*), sum(id) FROM filter_cse_names
        WHERE trim(lower(company_name)) REGEXP '^a1\$'
           OR trim(lower(company_name)) REGEXP '^a4\$'
    """
}
