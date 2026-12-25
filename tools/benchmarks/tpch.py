"""Validate and time TPC-H-derived queries over identical generated Parquet tables."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import re
import subprocess
import sys
import tempfile
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from importlib.metadata import version
from itertools import chain
from pathlib import Path
from statistics import median
from time import monotonic, perf_counter, sleep, time_ns
from typing import TypedDict
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session
from repark_dotnet._transport import _host_command

ROW_GROUP_SIZE = 32_768
MEMORY_BYTES = 256 << 20
STATE_ROWS = 1_000_000
SPILL_BYTES = 1 << 30
Value = str | int | dict[str, str] | None
Rows = list[list[Value]]


@dataclass(frozen=True)
class Workload:
    tables: tuple[str, ...]
    sql: str
    tie_breaker: str | None = None
    six_place_results: tuple[str, ...] = ()


class SessionOptions(TypedDict, total=False):
    join_strategy: str
    adaptive_aggregation: bool
    reorder_joins: bool
    runtime_join_filters: bool
    arrow_join_spill: bool
    fuse_distinct_count: bool
    join_predicate_pushdown: bool
    fuse_filtered_aggregate: bool
    range_distinct_count: bool
    direct_pair_reduction: bool
    unique_join_bounds: bool
    clustered_distinct_count: bool
    adaptive_parquet_pages: bool
    buffer_parquet_input: bool
    parallel_join_probe: bool
    fuse_multi_aggregate: bool
    reuse_parquet_pages: bool
    sparse_join_probe: bool
    compact_join_replay: bool
    reuse_parquet_filters: bool
    typed_distinct_count: bool
    clustered_pair_sort: bool
    compact_key_join: bool
    narrow_pair_spill: bool
    vectorized_join_probe: bool
    narrow_filter_output: bool
    batch_join_probe: bool
    batch_predicates: bool
    execution_parallelism: int
    batch_decimal_expressions: bool
    compact_string_groups: bool
    partial_aggregation: bool


QUERIES = {
    1: Workload(
        ("lineitem",),
        """
        SELECT l_returnflag, l_linestatus,
            SUM(l_quantity) AS sum_qty,
            SUM(l_extendedprice) AS sum_base_price,
            SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
            SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
            AVG(l_quantity) AS avg_qty, AVG(l_extendedprice) AS avg_price,
            AVG(l_discount) AS avg_disc, COUNT(*) AS count_order
        FROM lineitem
        WHERE l_shipdate <= DATE '1998-09-02'
        GROUP BY l_returnflag, l_linestatus
        ORDER BY l_returnflag, l_linestatus
        """,
        six_place_results=("avg_qty", "avg_price", "avg_disc"),
    ),
    2: Workload(
        ("part", "supplier", "partsupp", "nation", "region"),
        """
        SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
        FROM (
            SELECT p_partkey, p_mfgr FROM part
            WHERE p_size = 15 AND (
                p_type = 'STANDARD ANODIZED BRASS' OR p_type = 'STANDARD BURNISHED BRASS'
                OR p_type = 'STANDARD PLATED BRASS' OR p_type = 'STANDARD POLISHED BRASS'
                OR p_type = 'STANDARD BRUSHED BRASS' OR p_type = 'SMALL ANODIZED BRASS'
                OR p_type = 'SMALL BURNISHED BRASS' OR p_type = 'SMALL PLATED BRASS'
                OR p_type = 'SMALL POLISHED BRASS' OR p_type = 'SMALL BRUSHED BRASS'
                OR p_type = 'MEDIUM ANODIZED BRASS' OR p_type = 'MEDIUM BURNISHED BRASS'
                OR p_type = 'MEDIUM PLATED BRASS' OR p_type = 'MEDIUM POLISHED BRASS'
                OR p_type = 'MEDIUM BRUSHED BRASS' OR p_type = 'LARGE ANODIZED BRASS'
                OR p_type = 'LARGE BURNISHED BRASS' OR p_type = 'LARGE PLATED BRASS'
                OR p_type = 'LARGE POLISHED BRASS' OR p_type = 'LARGE BRUSHED BRASS'
                OR p_type = 'ECONOMY ANODIZED BRASS' OR p_type = 'ECONOMY BURNISHED BRASS'
                OR p_type = 'ECONOMY PLATED BRASS' OR p_type = 'ECONOMY POLISHED BRASS'
                OR p_type = 'ECONOMY BRUSHED BRASS' OR p_type = 'PROMO ANODIZED BRASS'
                OR p_type = 'PROMO BURNISHED BRASS' OR p_type = 'PROMO PLATED BRASS'
                OR p_type = 'PROMO POLISHED BRASS' OR p_type = 'PROMO BRUSHED BRASS'
            )
        ) AS p
        JOIN (SELECT ps_partkey AS p_partkey, ps_suppkey AS s_suppkey, ps_supplycost FROM partsupp) AS ps
            USING (p_partkey)
        JOIN (SELECT s_suppkey, s_acctbal, s_name, s_nationkey, s_address, s_phone, s_comment FROM supplier) AS s
            USING (s_suppkey)
        JOIN (SELECT n_nationkey AS s_nationkey, n_regionkey AS r_regionkey, n_name FROM nation) AS n
            USING (s_nationkey)
        JOIN (SELECT r_regionkey FROM region WHERE r_name = 'EUROPE') AS r USING (r_regionkey)
        JOIN (
            SELECT ps_partkey AS p_partkey, MIN(ps_supplycost) AS ps_supplycost
            FROM (SELECT ps_partkey, ps_suppkey AS s_suppkey, ps_supplycost FROM partsupp) AS regional_ps
            JOIN (SELECT s_suppkey, s_nationkey FROM supplier) AS regional_s USING (s_suppkey)
            JOIN (SELECT n_nationkey AS s_nationkey, n_regionkey AS r_regionkey FROM nation) AS regional_n
                USING (s_nationkey)
            JOIN (SELECT r_regionkey FROM region WHERE r_name = 'EUROPE') AS regional_r USING (r_regionkey)
            GROUP BY ps_partkey
        ) AS cheapest USING (p_partkey, ps_supplycost)
        ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
        LIMIT 100
        """,
    ),
    3: Workload(
        ("customer", "orders", "lineitem"),
        """
        SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
            o_orderdate, o_shippriority
        FROM (SELECT l_orderkey, l_extendedprice, l_discount FROM lineitem
              WHERE l_shipdate > DATE '1995-03-15') AS l
        JOIN (SELECT o_orderkey AS l_orderkey, o_custkey, o_orderdate, o_shippriority FROM orders
              WHERE o_orderdate < DATE '1995-03-15') AS o USING (l_orderkey)
        JOIN (SELECT c_custkey AS o_custkey FROM customer WHERE c_mktsegment = 'BUILDING') AS c
            USING (o_custkey)
        GROUP BY l_orderkey, o_orderdate, o_shippriority
        ORDER BY revenue DESC, o_orderdate, l_orderkey
        LIMIT 10
        """,
        tie_breaker="l_orderkey",
    ),
    4: Workload(
        ("orders", "lineitem"),
        """
        SELECT o_orderpriority, COUNT(*) AS order_count
        FROM (SELECT o_orderkey, o_orderpriority FROM orders
              WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01') AS o
        LEFT SEMI JOIN (SELECT l_orderkey AS o_orderkey FROM lineitem
                        WHERE l_commitdate < l_receiptdate) AS l USING (o_orderkey)
        GROUP BY o_orderpriority
        ORDER BY o_orderpriority
        """,
    ),
    5: Workload(
        ("customer", "orders", "lineitem", "supplier", "nation", "region"),
        """
        SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
        FROM (SELECT l_orderkey, l_suppkey, l_extendedprice, l_discount FROM lineitem) AS l
        JOIN (SELECT o_orderkey AS l_orderkey, o_custkey FROM orders
              WHERE o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01') AS o
            USING (l_orderkey)
        JOIN (SELECT c_custkey AS o_custkey, c_nationkey AS nationkey FROM customer) AS c USING (o_custkey)
        JOIN (SELECT s_suppkey AS l_suppkey, s_nationkey AS nationkey FROM supplier) AS s
            USING (l_suppkey, nationkey)
        JOIN (SELECT n_nationkey AS nationkey, n_regionkey AS r_regionkey, n_name FROM nation) AS n
            USING (nationkey)
        JOIN (SELECT r_regionkey FROM region WHERE r_name = 'ASIA') AS r USING (r_regionkey)
        GROUP BY n_name
        ORDER BY revenue DESC, n_name
        """,
        tie_breaker="n_name",
    ),
    6: Workload(
        ("lineitem",),
        """
        SELECT SUM(l_extendedprice * l_discount) AS revenue FROM lineitem
        WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
          AND l_discount >= 0.05BD AND l_discount <= 0.07BD AND l_quantity < 24
        """,
    ),
    7: Workload(
        ("supplier", "lineitem", "orders", "customer", "nation"),
        """
        SELECT supp_nation, cust_nation, l_year, SUM(volume) AS revenue
        FROM (
            SELECT supp_nation, cust_nation, YEAR(l_shipdate) AS l_year,
                l_extendedprice * (1 - l_discount) AS volume
            FROM (SELECT l_suppkey, l_orderkey, l_shipdate, l_extendedprice, l_discount FROM lineitem
                  WHERE l_shipdate >= DATE '1995-01-01' AND l_shipdate <= DATE '1996-12-31') AS l
            JOIN (SELECT s_suppkey AS l_suppkey, s_nationkey AS supp_nationkey FROM supplier) AS s
                USING (l_suppkey)
            JOIN (SELECT o_orderkey AS l_orderkey, o_custkey FROM orders) AS o USING (l_orderkey)
            JOIN (SELECT c_custkey AS o_custkey, c_nationkey AS cust_nationkey FROM customer) AS c
                USING (o_custkey)
            JOIN (SELECT n_nationkey AS supp_nationkey, n_name AS supp_nation FROM nation
                  WHERE n_name = 'FRANCE' OR n_name = 'GERMANY') AS n1 USING (supp_nationkey)
            JOIN (SELECT n_nationkey AS cust_nationkey, n_name AS cust_nation FROM nation
                  WHERE n_name = 'FRANCE' OR n_name = 'GERMANY') AS n2 USING (cust_nationkey)
            WHERE (supp_nation = 'FRANCE' AND cust_nation = 'GERMANY')
                OR (supp_nation = 'GERMANY' AND cust_nation = 'FRANCE')
        ) AS shipping
        GROUP BY supp_nation, cust_nation, l_year
        ORDER BY supp_nation, cust_nation, l_year
        """,
    ),
    8: Workload(
        ("part", "supplier", "lineitem", "orders", "customer", "nation", "region"),
        """
        SELECT o_year, CAST(brazil / total AS DECIMAL(30, 6)) AS mkt_share
        FROM (
            SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) AS brazil,
                   SUM(volume) AS total
            FROM (
                SELECT YEAR(o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, nation
                FROM (SELECT l_partkey, l_orderkey, l_suppkey, l_extendedprice, l_discount FROM lineitem) AS l
                JOIN (SELECT p_partkey AS l_partkey FROM part
                      WHERE p_type = 'ECONOMY ANODIZED STEEL') AS p USING (l_partkey)
                JOIN (SELECT o_orderkey AS l_orderkey, o_custkey, o_orderdate FROM orders
                      WHERE o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AS o USING (l_orderkey)
                JOIN (SELECT c_custkey AS o_custkey, c_nationkey FROM customer) AS c USING (o_custkey)
                JOIN (SELECT n_nationkey AS c_nationkey, n_regionkey FROM nation) AS n1 USING (c_nationkey)
                JOIN (SELECT r_regionkey AS n_regionkey FROM region WHERE r_name = 'AMERICA') AS r USING (n_regionkey)
                JOIN (SELECT s_suppkey AS l_suppkey, s_nationkey FROM supplier) AS s USING (l_suppkey)
                JOIN (SELECT n_nationkey AS s_nationkey, n_name AS nation FROM nation) AS n2 USING (s_nationkey)
            ) AS markets
            GROUP BY o_year
        ) AS shares ORDER BY o_year
        """,
        six_place_results=("mkt_share",),
    ),
    9: Workload(
        ("part", "supplier", "lineitem", "partsupp", "orders", "nation"),
        """
        SELECT nation, o_year, SUM(amount) AS sum_profit
        FROM (
            SELECT n_name AS nation, YEAR(o_orderdate) AS o_year,
                   l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
            FROM (SELECT l_partkey, l_suppkey, l_orderkey, l_extendedprice, l_discount, l_quantity
                  FROM lineitem) AS l
            JOIN (SELECT p_partkey AS l_partkey FROM part WHERE p_name LIKE '%green%') AS p USING (l_partkey)
            JOIN (SELECT ps_partkey AS l_partkey, ps_suppkey AS l_suppkey, ps_supplycost FROM partsupp) AS ps
                USING (l_partkey, l_suppkey)
            JOIN (SELECT o_orderkey AS l_orderkey, o_orderdate FROM orders) AS o USING (l_orderkey)
            JOIN (SELECT s_suppkey AS l_suppkey, s_nationkey FROM supplier) AS s USING (l_suppkey)
            JOIN (SELECT n_nationkey AS s_nationkey, n_name FROM nation) AS n USING (s_nationkey)
        ) AS profit
        GROUP BY nation, o_year ORDER BY nation, o_year DESC
        """,
    ),
    10: Workload(
        ("customer", "orders", "lineitem", "nation"),
        """
        SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
            c_acctbal, n_name, c_address, c_phone, c_comment
        FROM (SELECT l_orderkey, l_extendedprice, l_discount FROM lineitem WHERE l_returnflag = 'R') AS l
        JOIN (SELECT o_orderkey AS l_orderkey, o_custkey AS c_custkey FROM orders
              WHERE o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01') AS o
            USING (l_orderkey)
        JOIN (SELECT c_custkey, c_name, c_acctbal, c_nationkey, c_address, c_phone, c_comment FROM customer) AS c
            USING (c_custkey)
        JOIN (SELECT n_nationkey AS c_nationkey, n_name FROM nation) AS n USING (c_nationkey)
        GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
        ORDER BY revenue DESC, c_custkey
        LIMIT 20
        """,
        tie_breaker="c_custkey",
    ),
    11: Workload(
        ("partsupp", "supplier", "nation"),
        """
        SELECT ps_partkey, value
        FROM (
            SELECT ps_partkey, value, 1 AS threshold_key
            FROM (
                SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS value
                FROM (SELECT ps_partkey, ps_suppkey, ps_supplycost, ps_availqty FROM partsupp) AS ps
                JOIN (SELECT s_suppkey AS ps_suppkey, s_nationkey FROM supplier) AS s USING (ps_suppkey)
                JOIN (SELECT n_nationkey AS s_nationkey FROM nation WHERE n_name = 'GERMANY') AS n
                    USING (s_nationkey)
                GROUP BY ps_partkey
            ) AS grouped_inventory
        ) AS inventory
        JOIN (
            SELECT total_value * 0.0001BD AS threshold, 1 AS threshold_key
            FROM (
                SELECT SUM(ps_supplycost * ps_availqty) AS total_value
                FROM (SELECT ps_suppkey, ps_supplycost, ps_availqty FROM partsupp) AS ps
                JOIN (SELECT s_suppkey AS ps_suppkey, s_nationkey FROM supplier) AS s USING (ps_suppkey)
                JOIN (SELECT n_nationkey AS s_nationkey FROM nation WHERE n_name = 'GERMANY') AS n
                    USING (s_nationkey)
            ) AS global_total
        ) AS total USING (threshold_key)
        WHERE value > threshold
        ORDER BY value DESC, ps_partkey
        """,
        tie_breaker="ps_partkey",
    ),
    12: Workload(
        ("orders", "lineitem"),
        """
        SELECT l_shipmode,
            SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END)
                AS high_line_count,
            SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END)
                AS low_line_count
        FROM (SELECT l_orderkey, l_shipmode FROM lineitem
              WHERE (l_shipmode = 'MAIL' OR l_shipmode = 'SHIP')
                AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
                AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01') AS l
        JOIN (SELECT o_orderkey AS l_orderkey, o_orderpriority FROM orders) AS o USING (l_orderkey)
        GROUP BY l_shipmode
        ORDER BY l_shipmode
        """,
    ),
    13: Workload(
        ("customer", "orders"),
        """
        SELECT c_count, COUNT(*) AS custdist
        FROM (
            SELECT c_custkey, COUNT(o_orderkey) AS c_count
            FROM (SELECT c_custkey FROM customer) AS c
            LEFT JOIN (SELECT o_custkey AS c_custkey, o_orderkey FROM orders
                       WHERE o_comment NOT LIKE '%special%requests%') AS o USING (c_custkey)
            GROUP BY c_custkey
        ) AS c_orders
        GROUP BY c_count ORDER BY custdist DESC, c_count DESC
        """,
    ),
    14: Workload(
        ("lineitem", "part"),
        """
        SELECT CAST(100.00BD * promo / total AS DECIMAL(30, 6)) AS promo_revenue
        FROM (
            SELECT SUM(CASE WHEN p_type LIKE 'PROMO%' THEN revenue ELSE 0 END) AS promo, SUM(revenue) AS total
            FROM (
                SELECT l_partkey, l_extendedprice * (1 - l_discount) AS revenue
                FROM lineitem WHERE l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'
            ) AS l
            JOIN (SELECT p_partkey AS l_partkey, p_type FROM part) AS p USING (l_partkey)
        ) AS volumes
        """,
        six_place_results=("promo_revenue",),
    ),
    15: Workload(
        ("supplier", "lineitem"),
        """
        SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
        FROM (
            SELECT l_suppkey AS s_suppkey, SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
            FROM lineitem
            WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01'
            GROUP BY l_suppkey
        ) AS revenue
        JOIN (
            SELECT MAX(total_revenue) AS total_revenue
            FROM (
                SELECT SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
                FROM lineitem
                WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01'
                GROUP BY l_suppkey
            ) AS totals
        ) AS best USING (total_revenue)
        JOIN (SELECT s_suppkey, s_name, s_address, s_phone FROM supplier) AS s USING (s_suppkey)
        ORDER BY s_suppkey
        """,
    ),
    16: Workload(
        ("partsupp", "part", "supplier"),
        """
        SELECT p_brand, p_type, p_size, COUNT(DISTINCT ps_suppkey) AS supplier_cnt
        FROM (SELECT ps_partkey, ps_suppkey FROM partsupp) AS ps
        JOIN (SELECT p_partkey AS ps_partkey, p_brand, p_type, p_size FROM part
              WHERE p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%'
                AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)) AS p USING (ps_partkey)
        LEFT ANTI JOIN (SELECT s_suppkey AS ps_suppkey FROM supplier
                        WHERE s_comment LIKE '%Customer%Complaints%') AS s USING (ps_suppkey)
        GROUP BY p_brand, p_type, p_size
        ORDER BY supplier_cnt DESC, p_brand, p_type, p_size
        """,
    ),
    17: Workload(
        ("lineitem", "part"),
        """
        SELECT CAST(revenue / 7.0BD AS DECIMAL(30, 6)) AS avg_yearly
        FROM (
            SELECT SUM(l_extendedprice) AS revenue
            FROM (SELECT l_partkey, l_quantity, l_extendedprice FROM lineitem) AS l
            JOIN (SELECT p_partkey AS l_partkey FROM part
                  WHERE p_brand = 'Brand#23' AND p_container = 'MED BOX') AS p USING (l_partkey)
            JOIN (SELECT l_partkey, SUM(l_quantity) AS total_qty, COUNT(l_quantity) AS items
                  FROM lineitem GROUP BY l_partkey) AS q USING (l_partkey)
            WHERE l_quantity * 5 * items < total_qty
        ) AS prices
        """,
        six_place_results=("avg_yearly",),
    ),
    18: Workload(
        ("customer", "orders", "lineitem"),
        """
        SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice,
            SUM(l_quantity) AS `sum(l_quantity)`
        FROM (SELECT o_orderkey, o_custkey AS c_custkey, o_orderdate, o_totalprice FROM orders) AS o
        LEFT SEMI JOIN (
            SELECT o_orderkey
            FROM (
                SELECT l_orderkey AS o_orderkey, SUM(l_quantity) AS total_quantity
                FROM lineitem GROUP BY l_orderkey
            ) AS quantities
            WHERE total_quantity > 300
        ) AS large_orders USING (o_orderkey)
        JOIN (SELECT l_orderkey AS o_orderkey, l_quantity FROM lineitem) AS l USING (o_orderkey)
        JOIN (SELECT c_custkey, c_name FROM customer) AS c USING (c_custkey)
        GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
        ORDER BY o_totalprice DESC, o_orderdate, o_orderkey
        LIMIT 100
        """,
        tie_breaker="o_orderkey",
    ),
    19: Workload(
        ("lineitem", "part"),
        """
        SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue
        FROM (SELECT l_partkey, l_extendedprice, l_discount, l_quantity FROM lineitem
              WHERE (l_shipmode = 'AIR' OR l_shipmode = 'AIR REG')
                AND l_shipinstruct = 'DELIVER IN PERSON') AS l
        JOIN (SELECT p_partkey AS l_partkey, p_brand, p_container, p_size FROM part) AS p
            USING (l_partkey)
        WHERE (p_brand = 'Brand#12'
            AND (p_container = 'SM CASE' OR p_container = 'SM BOX'
                 OR p_container = 'SM PACK' OR p_container = 'SM PKG')
            AND l_quantity >= 1 AND l_quantity <= 11 AND p_size >= 1 AND p_size <= 5)
           OR (p_brand = 'Brand#23'
            AND (p_container = 'MED BAG' OR p_container = 'MED BOX'
                 OR p_container = 'MED PKG' OR p_container = 'MED PACK')
            AND l_quantity >= 10 AND l_quantity <= 20 AND p_size >= 1 AND p_size <= 10)
           OR (p_brand = 'Brand#34'
            AND (p_container = 'LG CASE' OR p_container = 'LG BOX'
                 OR p_container = 'LG PACK' OR p_container = 'LG PKG')
            AND l_quantity >= 20 AND l_quantity <= 30 AND p_size >= 1 AND p_size <= 15)
        """,
    ),
    20: Workload(
        ("supplier", "nation", "partsupp", "part", "lineitem"),
        """
        SELECT s_name, s_address
        FROM (SELECT s_suppkey, s_name, s_address, s_nationkey FROM supplier) AS s
        JOIN (SELECT n_nationkey AS s_nationkey FROM nation WHERE n_name = 'CANADA') AS n USING (s_nationkey)
        LEFT SEMI JOIN (
            SELECT s_suppkey
            FROM (SELECT ps_partkey, ps_suppkey AS s_suppkey, ps_availqty FROM partsupp) AS ps
            JOIN (SELECT p_partkey AS ps_partkey FROM part WHERE p_name LIKE 'forest%') AS p USING (ps_partkey)
            JOIN (SELECT l_partkey AS ps_partkey, l_suppkey AS s_suppkey, SUM(l_quantity) AS shipped
                  FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
                  GROUP BY l_partkey, l_suppkey) AS shipments USING (ps_partkey, s_suppkey)
            WHERE ps_availqty > 0.5BD * shipped
        ) AS eligible USING (s_suppkey)
        ORDER BY s_name
        """,
    ),
    21: Workload(
        ("supplier", "lineitem", "orders", "nation"),
        """
        SELECT s_name, COUNT(*) AS numwait
        FROM (SELECT l_orderkey AS o_orderkey, l_suppkey AS s_suppkey FROM lineitem
              WHERE l_receiptdate > l_commitdate) AS late
        JOIN (SELECT o_orderkey FROM orders WHERE o_orderstatus = 'F') AS o USING (o_orderkey)
        JOIN (SELECT s_suppkey, s_name, s_nationkey FROM supplier) AS s USING (s_suppkey)
        JOIN (SELECT n_nationkey AS s_nationkey FROM nation WHERE n_name = 'SAUDI ARABIA') AS n
            USING (s_nationkey)
        JOIN (
            SELECT o_orderkey
            FROM (
                SELECT o_orderkey, COUNT(*) AS supplier_count
                FROM (SELECT DISTINCT l_orderkey AS o_orderkey, l_suppkey FROM lineitem) AS suppliers
                GROUP BY o_orderkey
            ) AS counts
            WHERE supplier_count > 1
        ) AS multiple_suppliers USING (o_orderkey)
        JOIN (
            SELECT o_orderkey
            FROM (
                SELECT o_orderkey, COUNT(*) AS late_supplier_count
                FROM (SELECT DISTINCT l_orderkey AS o_orderkey, l_suppkey FROM lineitem
                      WHERE l_receiptdate > l_commitdate) AS late_suppliers
                GROUP BY o_orderkey
            ) AS late_counts
            WHERE late_supplier_count = 1
        ) AS sole_late_supplier USING (o_orderkey)
        GROUP BY s_name
        ORDER BY numwait DESC, s_name
        LIMIT 100
        """,
    ),
    22: Workload(
        ("customer", "orders"),
        """
        SELECT cntrycode, COUNT(*) AS numcust, SUM(c_acctbal) AS totacctbal
        FROM (
            SELECT c_custkey, SUBSTRING(c_phone, 1, 2) AS cntrycode, c_acctbal, 1 AS link
            FROM customer WHERE SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
        ) AS customers
        LEFT ANTI JOIN (SELECT o_custkey AS c_custkey FROM orders) AS o USING (c_custkey)
        JOIN (
            SELECT 1 AS link, SUM(c_acctbal) AS total_positive, COUNT(*) AS positives FROM customer
            WHERE c_acctbal > 0 AND SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
        ) AS threshold USING (link)
        WHERE c_acctbal * positives > total_positive
        GROUP BY cntrycode ORDER BY cntrycode
        """,
    ),
}


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def generate(
    root: Path, scale_factor: float, tables: Sequence[str]
) -> tuple[dict[str, dict[str, object]], dict[int, str], dict[str, object]]:
    import duckdb
    import duckdb_extension_tpch

    (extension,) = Path(duckdb_extension_tpch.__file__).parent.glob("extensions/*/tpch.duckdb_extension")
    database = root / "generator.duckdb"
    inputs = {}
    with duckdb.connect(str(database), config={"threads": "1", "memory_limit": "512MB"}) as connection:
        connection.execute("LOAD " + sql_string(str(extension)))
        canonical = dict(connection.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
        connection.execute("CALL dbgen(sf = ?)", [scale_factor])
        for table in tables:
            path = root / f"{table}.parquet"
            connection.execute(
                f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE {ROW_GROUP_SIZE})", [str(path)]
            )
            metadata = pq.read_metadata(path)
            inputs[table] = {
                "rows": metadata.num_rows,
                "row_groups": metadata.num_row_groups,
                "bytes": path.stat().st_size,
                "sha256": digest(path),
            }
    database.unlink()
    generator = {
        "duckdb": duckdb.__version__,
        "extension_package": version("duckdb-extension-tpch"),
        "extension_sha256": digest(extension),
        "seed": "TPC-H dbgen extension default deterministic seeds (no seed argument)",
        "threads": 1,
        "row_group_size": ROW_GROUP_SIZE,
        "compression": "snappy",
    }
    return inputs, canonical, generator


def oracle_sql(query: str, workload: Workload) -> str:
    """Preserve the extension's canonical query and add an explicit ranking tie-breaker."""
    if workload.tie_breaker is None:
        return query
    # ORDER BY is the final ordering in these canonical queries. Append a key
    # before a top-level LIMIT, if present, to stabilize ties across engines.
    ordering = re.search(r"\bORDER\s+BY\b[^;]+", query, re.IGNORECASE)
    if ordering is None:
        raise ValueError("Expected an ORDER BY clause in the canonical query")
    end = ordering.end()
    limit = re.search(r"\bLIMIT\b", ordering.group(), re.IGNORECASE)
    if limit is not None:
        end = ordering.start() + limit.start()
    return query[:end].rstrip() + ", " + workload.tie_breaker + " " + query[end:]


def normalize(
    rows: Iterable[Sequence[object]], columns: Sequence[str], six_place_results: Sequence[str], *, oracle: bool
) -> Rows:
    result = []
    for row in rows:
        normalized: list[Value] = []
        for name, value in zip(columns, row, strict=True):
            # DuckDB returns floating-point averages and ratios. RePark .NET's
            # decimal AVG and the explicit ratio projections have scale six.
            if oracle and name in six_place_results and isinstance(value, float):
                value = Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)
            if isinstance(value, Decimal):
                # Preserve exact values without making declared scale part of result identity.
                decimal_text = format(value, "f")
                decimal_text = decimal_text.rstrip("0").rstrip(".") if "." in decimal_text else decimal_text
                normalized.append({"decimal": "0" if value == 0 else decimal_text})
            elif isinstance(value, date):
                normalized.append({"date": value.isoformat()})
            elif value is None or isinstance(value, (int, str)):
                normalized.append(value)
            else:
                raise TypeError(f"Unexpected {name} value: {value!r} ({type(value).__name__})")
        result.append(normalized)
    return result


def check(columns: Sequence[str], rows: Rows, expected_columns: Sequence[str], expected: Rows) -> None:
    if columns != expected_columns:
        raise ValueError(f"Column names or order differ: {columns!r} versus {expected_columns!r}")
    if rows != expected:
        for i, (actual, wanted) in enumerate(zip(rows, expected)):
            if actual != wanted:
                raise ValueError(f"Row {i} differs: {actual!r} versus {wanted!r}")
        raise ValueError(f"Result row counts differ: {len(rows)} versus {len(expected)}")


def output_schema(schema: pa.Schema, previous: list[dict[str, object]] | None = None) -> list[dict[str, object]]:
    """Describe scalar output types without schema or field metadata, outside action timers."""
    fields: list[dict[str, object]] = []
    for field in schema:
        dtype = field.type
        arrow: dict[str, object]
        if pa.types.is_decimal(dtype):
            arrow = {"name": f"decimal{dtype.bit_width}", "precision": dtype.precision, "scale": dtype.scale}
        elif pa.types.is_integer(dtype):
            prefix = "u" if pa.types.is_unsigned_integer(dtype) else ""
            arrow = {"name": f"{prefix}int{dtype.bit_width}"}
        elif pa.types.is_floating(dtype):
            arrow = {"name": f"float{dtype.bit_width}"}
        else:
            names = (
                (pa.types.is_null, "null"),
                (pa.types.is_boolean, "bool"),
                (pa.types.is_string, "string"),
                (pa.types.is_large_string, "large_string"),
                (pa.types.is_date32, "date32"),
                (pa.types.is_date64, "date64"),
            )
            name = next((name for matches, name in names if matches(dtype)), None)
            if name is None:
                raise ValueError(f"Unsupported RePark .NET output Arrow type: {dtype}")
            arrow = {"name": name}
        fields.append({"name": field.name, "type": arrow, "nullable": field.nullable})
    if previous is not None and fields != previous:
        raise ValueError("RePark .NET output_schema changed between actions or sessions")
    return fields


def timings(cold: list[float], warm: list[float], setup: list[float], profile: object) -> dict[str, object]:
    return {
        "setup_seconds": setup,
        "cold_seconds": cold,
        "warm_seconds": warm,
        "cold_median_seconds": median(cold),
        "warm_median_seconds": median(warm),
        "profile": profile,
    }


def duckdb_query(
    root: Path, workload: Workload, sql: str, args: argparse.Namespace
) -> tuple[list[str], Rows, dict[str, object]]:
    import duckdb

    columns: list[str] = []
    expected: Rows = []
    cold: list[float] = []
    warm: list[float] = []
    setup: list[float] = []
    profile = None
    for run in range(args.runs):
        started = perf_counter()
        with duckdb.connect(
            config={
                "threads": str(args.duckdb_threads),
                "memory_limit": "512MB",
                "temp_directory": str(root / "duckdb-temp"),
            }
        ) as connection:
            for table in workload.tables:
                connection.read_parquet(str(root / f"{table}.parquet")).create_view(table)
            setup.append(perf_counter() - started)
            for repeat in range(1 + args.warm_repeats):
                started = perf_counter()
                cursor = connection.execute(sql)
                result = cursor.fetchall()
                elapsed = perf_counter() - started
                names = [column[0] for column in cursor.description]
                rows = normalize(result, names, workload.six_place_results, oracle=True)
                if run == repeat == 0:
                    columns, expected = names, rows
                check(names, rows, columns, expected)
                (cold if repeat == 0 else warm).append(elapsed)
            if run == args.runs - 1:
                profile_path = root / "duckdb-profile.json"
                connection.execute("PRAGMA enable_profiling = 'json'")
                connection.execute("SET profiling_output = " + sql_string(str(profile_path)))
                cursor = connection.execute(sql)
                result = cursor.fetchall()
                names = [column[0] for column in cursor.description]
                check(names, normalize(result, names, workload.six_place_results, oracle=True), columns, expected)
                profile = json.loads(profile_path.read_text())
                profile_path.unlink()
    return columns, expected, timings(cold, warm, setup, profile)


def worker_probe() -> tuple[float, float]:
    """Measure a fresh worker's first parse and its repeat without warming a query session."""
    from repark_dotnet._transport import text_result
    from repark_dotnet._worker import WorkerSlot

    with closing(WorkerSlot(automatic=False)) as worker:
        samples: list[float] = []
        for _ in range(2):
            request = {
                "action": "parseSql",
                "version": 3,
                "queryId": str(uuid4()),
                "sql": "SELECT id FROM probe",
                "options": {"timeoutMilliseconds": 30000},
            }
            started = perf_counter()
            response = text_result(request, worker=worker)
            samples.append(perf_counter() - started)
            if not isinstance(json.loads(response), dict):
                raise ValueError("Expected a parsed plan from the diagnostic worker")
    return samples[0], samples[1]


def worker_arrow_pool(session: Session, expected: str) -> str:
    """Verify the existing worker after timing without requesting allocator cleanup."""
    from repark_dotnet._transport import text_result

    worker = session._worker
    if worker is None or worker._process is None:
        raise ValueError("Missing query worker for Arrow pool verification")
    process = worker._process
    request = {
        "version": 3,
        "action": "workerMemory",
        "queryId": str(uuid4()),
        "options": {"timeoutMilliseconds": 30000},
        "releaseUnused": False,
    }
    result = json.loads(text_result(request, worker=worker))
    if (
        worker._process is not process
        or not isinstance(result, dict)
        or result.get("workerPid") != process.pid
        or result.get("scope") != "process_snapshot"
        or result.get("releaseUnusedRequested") is not False
    ):
        raise ValueError("Invalid query worker identity or Arrow pool observation")
    pool = result.get("defaultPool")
    backend = pool.get("backendName") if isinstance(pool, dict) else None
    if not isinstance(backend, str) or backend != expected:
        raise ValueError(f"Expected Arrow pool {expected}, observed {backend!r}")
    return backend


def repark_dotnet_query(
    root: Path, workload: Workload, columns: list[str], expected: Rows, args: argparse.Namespace
) -> dict[str, object]:
    cold: list[float] = []
    warm: list[float] = []
    setup: list[float] = []
    profile = None
    additional_profiles: list[dict[str, object]] = []
    observed_pools: list[str] = []
    phases: dict[str, list[float]] = {}
    schema_evidence: list[dict[str, object]] | None = None
    synchronized: list[dict[str, object]] = []
    spill_root = root
    if getattr(args, "synchronize_directory", None) is not None:
        spill_root = root / "repark-spill"
        spill_root.mkdir(exist_ok=True)
    session_options: SessionOptions = {}
    if args.join_strategy != "auto":
        session_options["join_strategy"] = args.join_strategy
    if args.ordered_aggregation:
        session_options["adaptive_aggregation"] = False
    if args.preserve_join_order:
        session_options["reorder_joins"] = False
    if args.no_runtime_join_filters:
        session_options["runtime_join_filters"] = False
    if args.no_arrow_join_spill:
        session_options["arrow_join_spill"] = False
    if args.no_fuse_distinct_count:
        session_options["fuse_distinct_count"] = False
    if args.execution_parallelism > 1:
        session_options["execution_parallelism"] = args.execution_parallelism
    if args.no_join_predicate_pushdown:
        session_options["join_predicate_pushdown"] = False
    if args.no_fuse_filtered_aggregate:
        session_options["fuse_filtered_aggregate"] = False
    if args.no_range_distinct_count:
        session_options["range_distinct_count"] = False
    if args.no_direct_pair_reduction:
        session_options["direct_pair_reduction"] = False
    if args.no_unique_join_bounds:
        session_options["unique_join_bounds"] = False
    if args.no_clustered_distinct_count:
        session_options["clustered_distinct_count"] = False
    if args.no_adaptive_parquet_pages:
        session_options["adaptive_parquet_pages"] = False
    if args.buffer_parquet_input:
        session_options["buffer_parquet_input"] = True
    if args.no_parallel_join_probe:
        session_options["parallel_join_probe"] = False
    if args.no_fuse_multi_aggregate:
        session_options["fuse_multi_aggregate"] = False
    if args.no_reuse_parquet_pages:
        session_options["reuse_parquet_pages"] = False
    if args.no_sparse_join_probe:
        session_options["sparse_join_probe"] = False
    if args.no_compact_join_replay:
        session_options["compact_join_replay"] = False
    if args.no_reuse_parquet_filters:
        session_options["reuse_parquet_filters"] = False
    if args.no_typed_distinct_count:
        session_options["typed_distinct_count"] = False
    if args.no_clustered_pair_sort:
        session_options["clustered_pair_sort"] = False
    if args.no_compact_key_join:
        session_options["compact_key_join"] = False
    if args.no_narrow_pair_spill:
        session_options["narrow_pair_spill"] = False
    if args.no_vectorized_join_probe:
        session_options["vectorized_join_probe"] = False
    if args.no_narrow_filter_output:
        session_options["narrow_filter_output"] = False
    if args.no_batch_join_probe:
        session_options["batch_join_probe"] = False
    if args.no_batch_predicates:
        session_options["batch_predicates"] = False
    if args.no_batch_decimal_expressions:
        session_options["batch_decimal_expressions"] = False
    if args.no_compact_string_groups:
        session_options["compact_string_groups"] = False
    if args.no_partial_aggregation:
        session_options["partial_aggregation"] = False
    for run in range(args.runs):
        started = perf_counter()
        with Session(
            batch_size=args.batch_size,
            parquet_parallelism=args.parquet_parallelism,
            reuse_worker=True,
            max_memory_bytes=args.max_memory_bytes,
            max_state_rows=args.max_state_rows,
            max_spill_bytes=args.max_spill_bytes,
            spill_directory=None if args.no_spill else spill_root,
            **session_options,
        ) as session:
            for table in workload.tables:
                session.read.parquet(root / f"{table}.parquet").createOrReplaceTempView(table)
            setup.append(perf_counter() - started)
            for repeat in range(1 + args.warm_repeats):
                name = f"session{run}.{'cold' if repeat == 0 else f'warm{repeat}'}"
                with synchronized_action(args, name, synchronized):
                    started = perf_counter()
                    frame = session.sql(workload.sql)
                    if args.phase_timings:
                        with frame.iter_batches() as stream:
                            # The framed worker flushes the schema before it pulls the first batch.
                            schema_at = perf_counter() if args.schema_timings else None
                            first = next(stream, None)
                            first_at = perf_counter()
                            batches = chain(() if first is None else (first,), stream)
                            table_result = pa.Table.from_batches(batches, schema=stream.schema)
                        arrow_at = perf_counter()
                    else:
                        table_result = frame.toArrow()
                    # Match DuckDB's Python materialization of all results, including result column order.
                    result = table_result.to_pylist()
                    finished = perf_counter()
                elapsed = finished - started
                schema_evidence = output_schema(table_result.schema, schema_evidence)
                if args.phase_timings:
                    phase = "cold" if repeat == 0 else "warm"
                    # For an empty stream the first pull observes EOF.
                    if schema_at is not None:
                        phases.setdefault(f"{phase}_schema", []).append(schema_at - started)
                    phases.setdefault(f"{phase}_first_pull", []).append(first_at - started)
                    phases.setdefault(f"{phase}_arrow", []).append(arrow_at - started)
                    phases.setdefault(f"{phase}_python", []).append(finished - arrow_at)
                names = table_result.column_names
                rows = normalize((tuple(row[name] for name in names) for row in result), names, (), oracle=False)
                check(names, rows, columns, expected)
                (cold if repeat == 0 else warm).append(elapsed)
            if run == args.runs - 1:
                # Profiling re-executes the plan. Keep all diagnostics after the last timed action.
                for index in range(args.profile_repeats):
                    with synchronized_action(args, f"profile{index}", synchronized):
                        observation = frame.profile()
                    if args.no_spill and observation["spillBytesWritten"] != 0:
                        raise ValueError("RePark .NET reported a spill in no-spill mode")
                    if observation["currentMemoryBytes"] or observation["currentSpillBytes"]:
                        raise ValueError("RePark .NET retained resources after profiling")
                    if observation["outputRows"] != len(expected):
                        raise ValueError("RePark .NET profile returned an unexpected row count")
                    if index:
                        additional_profiles.append(observation)
                    else:
                        profile = observation
            if expected_pool := getattr(args, "expect_arrow_pool", None):
                observed_pools.append(worker_arrow_pool(session, expected_pool))
    if schema_evidence is None:
        raise ValueError("Missing RePark .NET output_schema evidence")
    report = timings(cold, warm, setup, profile)
    report["output_schema"] = schema_evidence
    if observed_pools:
        report["observed_arrow_pools"] = observed_pools
    if getattr(args, "synchronize_directory", None) is not None:
        if any(spill_root.iterdir()):
            raise ValueError("RePark .NET left spill files after closing synchronized sessions")
        report["synchronized_actions"] = synchronized
        report["remaining_spill_files"] = 0
    if additional_profiles:
        report["additional_profiles"] = additional_profiles
    if args.phase_timings:
        for _ in range(args.runs):
            initial, repeat_parse = worker_probe()
            phases.setdefault("worker_first_parse", []).append(initial)
            phases.setdefault("worker_repeat_parse", []).append(repeat_parse)
        report["phase_seconds"] = phases
    return report


def query_barrier(directory: Path, name: str, client: int, clients: int, timeout: float) -> None:
    """A fresh local directory is shared only by clients in one matrix invocation."""
    (directory / f"{name}.{client}.ready").touch(exist_ok=False)
    deadline = monotonic() + timeout
    while True:
        if (directory / "aborted").exists():
            raise RuntimeError("Synchronized client failed")
        if all((directory / f"{name}.{index}.ready").is_file() for index in range(clients)):
            return
        if monotonic() >= deadline:
            (directory / "aborted").touch()
            raise TimeoutError(f"Timed out waiting for synchronized action {name}")
        sleep(0.02)


@contextmanager
def synchronized_action(args: argparse.Namespace, name: str, observations: list[dict[str, object]]) -> Iterator[None]:
    directory: Path | None = getattr(args, "synchronize_directory", None)
    if directory is None:
        yield
        return
    query_barrier(
        directory,
        f"q{args.synchronize_query}.{name}",
        args.synchronize_client,
        args.synchronize_clients,
        args.synchronize_timeout,
    )
    start = time_ns()
    try:
        yield
    except BaseException:
        (directory / "aborted").touch()
        raise
    observations.append({"name": name, "start_utc_ns": start, "end_utc_ns": time_ns()})


@contextmanager
def memory_phase(windows: list[dict[str, object]] | None, name: str) -> Iterator[None]:
    """Mark complete driver calls outside their timed actions. Linux reports ru_maxrss in KiB."""
    if windows is None:
        yield
        return

    import resource

    start = time_ns()
    yield
    end = time_ns()
    windows.append(
        {
            "name": name,
            "start_utc_ns": start,
            "end_utc_ns": end,
            "driver_peak_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        }
    )


def dotnet_tiering() -> dict[str, str]:
    """Record only explicit overrides passed to the worker, before starting it."""
    overrides: dict[str, str] = {}
    for prefix in ("DOTNET", "COMPlus"):
        for setting in ("TieredCompilation", "TieredPGO"):
            name = f"{prefix}_{setting}"
            if (value := os.getenv(name)) is not None:
                if value not in ("0", "1"):
                    raise ValueError(f"Set {name} to 0 or 1 or leave it unset for this benchmark")
                overrides[name] = value
    return overrides


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-factor", type=float, default=0.01, help="TPC-H scale factor, from 0.001 to 1")
    parser.add_argument("--queries", default=",".join(map(str, QUERIES)), help="Comma-separated TPC-H query numbers")
    parser.add_argument("--runs", type=int, default=3, help="Independent sessions per engine and query")
    parser.add_argument(
        "--profile-repeats",
        type=int,
        default=1,
        help="Native profile executions after timing the final session, from 1 to 128",
    )
    parser.add_argument("--warm-repeats", type=int, default=1, help="Timed repeats after each session's cold action")
    parser.add_argument(
        "--phase-timings", action="store_true", help="Measure worker probes, first pull, Arrow and Python"
    )
    parser.add_argument(
        "--schema-timings",
        action="store_true",
        help="Time Arrow schema arrival within first pull (requires --phase-timings)",
    )
    parser.add_argument(
        "--memory-phases", action="store_true", help="Record Linux driver peaks and resource timeline boundaries"
    )
    parser.add_argument("--synchronize-directory", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--synchronize-client", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--synchronize-clients", type=int, default=1, help=argparse.SUPPRESS)
    parser.add_argument("--synchronize-timeout", type=float, default=120, help=argparse.SUPPRESS)
    parser.add_argument("--batch-size", type=int, default=8192, help="RePark .NET logical rows per batch")
    parser.add_argument("--execution-parallelism", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--no-join-predicate-pushdown", action="store_true", help="Disable 0.19 pre-join filters")
    parser.add_argument(
        "--no-fuse-filtered-aggregate", action="store_true", help="Disable 0.20 fuse filtered aggregate"
    )
    parser.add_argument("--no-range-distinct-count", action="store_true", help="Disable range distinct count")
    parser.add_argument("--no-direct-pair-reduction", action="store_true", help="Disable direct pair reduction")
    parser.add_argument("--no-unique-join-bounds", action="store_true", help="Disable unique join bounds")
    parser.add_argument("--no-clustered-distinct-count", action="store_true", help="Disable clustered distinct count")
    parser.add_argument("--no-adaptive-parquet-pages", action="store_true", help="Disable adaptive parquet pages")
    parser.add_argument("--no-parallel-join-probe", action="store_true", help="Disable parallel join probe")
    parser.add_argument("--no-fuse-multi-aggregate", action="store_true", help="Disable fuse multi aggregate")
    parser.add_argument("--no-reuse-parquet-pages", action="store_true", help="Disable reuse parquet pages")
    parser.add_argument("--no-sparse-join-probe", action="store_true", help="Disable sparse join probe")
    parser.add_argument("--no-compact-join-replay", action="store_true", help="Disable compact join replay")
    parser.add_argument("--no-reuse-parquet-filters", action="store_true", help="Disable reuse parquet filters")
    parser.add_argument("--no-typed-distinct-count", action="store_true", help="Disable typed distinct count")
    parser.add_argument("--no-clustered-pair-sort", action="store_true", help="Disable clustered pair sort")
    parser.add_argument("--no-compact-key-join", action="store_true", help="Disable compact key join")
    parser.add_argument("--no-narrow-pair-spill", action="store_true", help="Disable narrow pair spill")
    parser.add_argument("--no-vectorized-join-probe", action="store_true", help="Disable 0.20 vectorized join probe")
    parser.add_argument("--no-narrow-filter-output", action="store_true", help="Disable 0.20 narrow filter output")
    parser.add_argument("--no-batch-join-probe", action="store_true", help="Disable 0.19 batch join probes")
    parser.add_argument("--no-batch-predicates", action="store_true", help="Disable 0.18 predicate masks")
    parser.add_argument("--parquet-parallelism", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--buffer-parquet-input", action="store_true", help="Buffer enlarged local Parquet pulls")
    parser.add_argument("--duckdb-threads", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--max-memory-bytes", type=int, default=MEMORY_BYTES)
    parser.add_argument("--max-state-rows", type=int, default=STATE_ROWS)
    parser.add_argument("--max-spill-bytes", type=int, default=SPILL_BYTES)
    parser.add_argument("--no-spill", action="store_true", help="Disable RePark .NET spill operators")
    parser.add_argument("--join-strategy", choices=("auto", "build_right"), default="auto")
    parser.add_argument(
        "--preserve-join-order",
        action="store_true",
        help="Disable join reordering (requires RePark .NET 0.15 or later)",
    )
    parser.add_argument(
        "--no-runtime-join-filters",
        action="store_true",
        help="Disable runtime join filters (requires RePark .NET 0.15 or later)",
    )
    parser.add_argument(
        "--no-arrow-join-spill",
        action="store_true",
        help="Disable Arrow join spill encoding (requires RePark .NET 0.16 or later)",
    )
    parser.add_argument(
        "--no-fuse-distinct-count",
        action="store_true",
        help="Disable fuse distinct count (requires RePark .NET 0.17 or later)",
    )
    parser.add_argument(
        "--no-batch-decimal-expressions",
        action="store_true",
        help="Disable batch decimal expressions (requires RePark .NET 0.17 or later)",
    )
    parser.add_argument(
        "--no-compact-string-groups",
        action="store_true",
        help="Disable compact string groups (requires RePark .NET 0.17 or later)",
    )
    parser.add_argument(
        "--no-partial-aggregation",
        action="store_true",
        help="Disable partial aggregation (requires RePark .NET 0.16 or later)",
    )
    parser.add_argument(
        "--ordered-aggregation",
        action="store_true",
        help="Disable adaptive spill aggregation (requires RePark .NET 0.14 or later)",
    )
    parser.add_argument("--output", type=Path, help="Also save JSON to this file")
    parser.add_argument(
        "--expect-arrow-pool",
        choices=("system", "mimalloc", "jemalloc"),
        help="Verify each .NET worker after all timed actions and profiles. Does not select the allocator.",
    )
    args = parser.parse_args()
    try:
        tiering = dotnet_tiering()
    except ValueError as exc:
        parser.error(str(exc))
    if args.schema_timings and not args.phase_timings:
        parser.error("--schema-timings requires --phase-timings")
    if args.memory_phases and sys.platform != "linux":
        parser.error("--memory-phases requires Linux")
    if args.synchronize_directory is not None:
        if not args.memory_phases or not args.synchronize_directory.is_dir():
            parser.error("synchronization requires --memory-phases and an existing fresh directory")
        if not 1 <= args.synchronize_clients <= 8 or not 0 <= args.synchronize_client < args.synchronize_clients:
            parser.error("invalid synchronized client placement")
        if not math.isfinite(args.synchronize_timeout) or not 0 < args.synchronize_timeout <= 3600:
            parser.error("synchronize-timeout must be finite and between 0 and 3600 seconds")
    windows: list[dict[str, object]] | None = [] if args.memory_phases else None
    if not 1 <= args.batch_size <= 2**31 - 1:
        parser.error("batch-size must be a positive 32-bit integer")
    if not 1 <= args.profile_repeats <= 128:
        parser.error("profile-repeats must be between 1 and 128")
    if not 0.001 <= args.scale_factor <= 1:
        parser.error("scale-factor must be between 0.001 and 1")
    if min(args.runs, args.warm_repeats, args.max_memory_bytes, args.max_state_rows, args.max_spill_bytes) < 1:
        parser.error("runs, warm repeats and resource limits must be positive")
    try:
        selected = list(map(int, args.queries.split(",")))
    except ValueError:
        parser.error("queries must be comma-separated integers")
    if len(selected) != len(set(selected)) or not set(selected) <= QUERIES.keys():
        parser.error(f"select unique query numbers from {list(QUERIES)}")
    tables = sorted({table for query in selected for table in QUERIES[query].tables})
    engine_identity = json.loads(subprocess.check_output([*_host_command(), "--identity"], timeout=10))
    started = perf_counter()
    reports: dict[str, dict[str, object]] = {}
    with tempfile.TemporaryDirectory(prefix="repark-dotnet-tpch-") as scratch:
        root = Path(scratch)
        with memory_phase(windows, "generation"):
            inputs, canonical, generator = generate(root, args.scale_factor, tables)
        generation_seconds = perf_counter() - started
        for number in selected:
            workload = QUERIES[number]
            reference_sql = oracle_sql(canonical[number], workload)
            report: dict[str, object] = {
                "canonical_sql": canonical[number],
                "reference_sql": reference_sql,
                "repark_dotnet_sql": workload.sql.strip(),
                "tables": workload.tables,
                "verified": False,
            }
            reports[str(number)] = report
            stage = "duckdb"
            try:
                with memory_phase(windows, f"{number}.duckdb"):
                    columns, rows, report["duckdb"] = duckdb_query(root, workload, reference_sql, args)
                report["columns"] = columns
                report["rows"] = rows
                stage = "repark_dotnet"
                args.synchronize_query = number
                with memory_phase(windows, f"{number}.repark_dotnet"):
                    report["repark_dotnet"] = repark_dotnet_query(root, workload, columns, rows, args)
                report["verified"] = True
            except Exception as exc:
                if args.synchronize_directory is not None:
                    (args.synchronize_directory / "aborted").touch()
                report["error"] = {"stage": stage, "type": type(exc).__name__, "message": str(exc)}
    success = all(report["verified"] for report in reports.values())
    evidence = {
        "workload": "tpch-derived-parquet-v1",
        "verified": success,
        "host": {"node": platform.node(), "architecture": platform.machine(), "platform": platform.platform()},
        "repark_dotnet": {"package": version("repark-dotnet"), "native_identity": engine_identity},
        "generator": generator,
        "scale_factor": args.scale_factor,
        "runs": args.runs,
        "warm_repeats": args.warm_repeats,
        **({"profile_repeats": args.profile_repeats} if args.profile_repeats > 1 else {}),
        **({"phase_timings": True} if args.phase_timings else {}),
        **({"schema_timings": True} if args.schema_timings else {}),
        "batch_size": args.batch_size,
        "dotnet_tiering": tiering,
        "execution_parallelism": args.execution_parallelism,
        "no_join_predicate_pushdown": args.no_join_predicate_pushdown,
        "no_fuse_filtered_aggregate": args.no_fuse_filtered_aggregate,
        "no_range_distinct_count": args.no_range_distinct_count,
        "no_direct_pair_reduction": args.no_direct_pair_reduction,
        "no_unique_join_bounds": args.no_unique_join_bounds,
        "no_clustered_distinct_count": args.no_clustered_distinct_count,
        "no_adaptive_parquet_pages": args.no_adaptive_parquet_pages,
        "no_parallel_join_probe": args.no_parallel_join_probe,
        "no_fuse_multi_aggregate": args.no_fuse_multi_aggregate,
        "no_reuse_parquet_pages": args.no_reuse_parquet_pages,
        "no_sparse_join_probe": args.no_sparse_join_probe,
        "no_compact_join_replay": args.no_compact_join_replay,
        "no_reuse_parquet_filters": args.no_reuse_parquet_filters,
        "no_typed_distinct_count": args.no_typed_distinct_count,
        "no_clustered_pair_sort": args.no_clustered_pair_sort,
        "no_compact_key_join": args.no_compact_key_join,
        "no_narrow_pair_spill": args.no_narrow_pair_spill,
        "no_vectorized_join_probe": args.no_vectorized_join_probe,
        "no_narrow_filter_output": args.no_narrow_filter_output,
        "no_batch_join_probe": args.no_batch_join_probe,
        "no_batch_predicates": args.no_batch_predicates,
        "parquet_parallelism": args.parquet_parallelism,
        "buffer_parquet_input": args.buffer_parquet_input,
        "duckdb_threads": args.duckdb_threads,
        "duckdb_memory_limit": "512MB",
        "join_strategy": args.join_strategy,
        "preserve_join_order": args.preserve_join_order,
        "no_runtime_join_filters": args.no_runtime_join_filters,
        "no_arrow_join_spill": args.no_arrow_join_spill,
        "no_fuse_distinct_count": args.no_fuse_distinct_count,
        "no_batch_decimal_expressions": args.no_batch_decimal_expressions,
        "no_compact_string_groups": args.no_compact_string_groups,
        "no_partial_aggregation": args.no_partial_aggregation,
        "ordered_aggregation": args.ordered_aggregation,
        "repark_dotnet_limits": {
            "spill_enabled": not args.no_spill,
            "max_memory_bytes": args.max_memory_bytes,
            "max_state_rows": args.max_state_rows,
            "max_spill_bytes": args.max_spill_bytes,
        },
        "generation_seconds": generation_seconds,
        "inputs": inputs,
        "queries": reports,
    }
    if args.expect_arrow_pool:
        evidence["arrow_pool"] = args.expect_arrow_pool
    if windows is not None:
        evidence["memory_phases"] = {"process_group": os.getpgrp(), "windows": windows}
    encoded = json.dumps(evidence, indent=2, allow_nan=False)
    if args.output is not None:
        args.output.write_text(encoded + "\n")
    print(encoded)
    if not success:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
