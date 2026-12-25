# Copyright 2026 Yu Lei <leiysky@outlook.com>
#
# Licensed under the Goose Community License 1.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License in the LICENSE file at the
# root of this repository.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Local end-to-end TPC-CH benchmark & correctness suite:
Real PostgreSQL 16 container + s1 S3 server + Iceberg REST + Postberg
+ DuckDB 2.0.1 + GooseDB cross-validation across all 22 CH-benCHmark queries.
"""

import argparse
import csv
import io
import re
from decimal import Decimal
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import signal
import subprocess as sp
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_POSTBERG = Path(os.environ.get("POSTBERG_BIN", str(ROOT / "target/release/postberg")))
DEFAULT_S1 = Path(os.environ.get("S1_BIN") or shutil.which("s1") or "s1")
DEFAULT_DUCKDB = Path(os.environ.get("DUCKDB_BIN") or shutil.which("duckdb") or "duckdb")
DEFAULT_GOOSE = Path(os.environ.get("GOOSE_BIN") or shutil.which("goose") or "goose")

TABLES = [
    "region",
    "nation",
    "supplier",
    "warehouse",
    "district",
    "customer",
    "history",
    "item",
    "stock",
    "orders",
    "new_order",
    "order_line",
]

DDL_SQL = """
CREATE TABLE region (
    r_regionkey INTEGER PRIMARY KEY,
    r_name      VARCHAR(55) NOT NULL,
    r_comment   VARCHAR(152) NOT NULL
);

CREATE TABLE nation (
    n_nationkey INTEGER PRIMARY KEY,
    n_code      VARCHAR(2) NOT NULL,
    n_name      VARCHAR(25) NOT NULL,
    n_regionkey INTEGER NOT NULL,
    n_comment   VARCHAR(152) NOT NULL
);

CREATE TABLE supplier (
    su_suppkey   INTEGER PRIMARY KEY,
    su_name      VARCHAR(25) NOT NULL,
    su_address   VARCHAR(40) NOT NULL,
    su_nationkey INTEGER NOT NULL,
    su_phone     VARCHAR(15) NOT NULL,
    su_acctbal   NUMERIC(12, 2) NOT NULL,
    su_comment   VARCHAR(101) NOT NULL
);

CREATE TABLE warehouse (
    w_id       INTEGER PRIMARY KEY,
    w_name     VARCHAR(10) NOT NULL,
    w_street_1 VARCHAR(20) NOT NULL,
    w_street_2 VARCHAR(20) NOT NULL,
    w_city     VARCHAR(20) NOT NULL,
    w_state    VARCHAR(2) NOT NULL,
    w_zip      VARCHAR(9) NOT NULL,
    w_tax      NUMERIC(4, 4) NOT NULL,
    w_ytd      NUMERIC(12, 2) NOT NULL
);

CREATE TABLE district (
    d_w_id      INTEGER NOT NULL,
    d_id        INTEGER NOT NULL,
    d_name      VARCHAR(10) NOT NULL,
    d_street_1  VARCHAR(20) NOT NULL,
    d_street_2  VARCHAR(20) NOT NULL,
    d_city      VARCHAR(20) NOT NULL,
    d_state     VARCHAR(2) NOT NULL,
    d_zip       VARCHAR(9) NOT NULL,
    d_tax       NUMERIC(4, 4) NOT NULL,
    d_ytd       NUMERIC(12, 2) NOT NULL,
    d_next_o_id INTEGER NOT NULL,
    PRIMARY KEY (d_w_id, d_id)
);

CREATE TABLE customer (
    c_w_id         INTEGER NOT NULL,
    c_d_id         INTEGER NOT NULL,
    c_id           INTEGER NOT NULL,
    c_first        VARCHAR(16) NOT NULL,
    c_middle       VARCHAR(2) NOT NULL,
    c_last         VARCHAR(16) NOT NULL,
    c_street_1     VARCHAR(20) NOT NULL,
    c_street_2     VARCHAR(20) NOT NULL,
    c_city         VARCHAR(20) NOT NULL,
    c_state        VARCHAR(2) NOT NULL,
    c_zip          VARCHAR(9) NOT NULL,
    c_phone        VARCHAR(16) NOT NULL,
    c_since        TIMESTAMP NOT NULL,
    c_credit       VARCHAR(2) NOT NULL,
    c_credit_lim   NUMERIC(12, 2) NOT NULL,
    c_discount     NUMERIC(4, 4) NOT NULL,
    c_balance      NUMERIC(12, 2) NOT NULL,
    c_ytd_payment  NUMERIC(12, 2) NOT NULL,
    c_payment_cnt  INTEGER NOT NULL,
    c_delivery_cnt INTEGER NOT NULL,
    c_data         VARCHAR(500) NOT NULL,
    PRIMARY KEY (c_w_id, c_d_id, c_id)
);

CREATE TABLE history (
    h_id     BIGSERIAL PRIMARY KEY,
    h_c_id   INTEGER NOT NULL,
    h_c_d_id INTEGER NOT NULL,
    h_c_w_id INTEGER NOT NULL,
    h_d_id   INTEGER NOT NULL,
    h_w_id   INTEGER NOT NULL,
    h_date   TIMESTAMP NOT NULL,
    h_amount NUMERIC(6, 2) NOT NULL,
    h_data   VARCHAR(24) NOT NULL
);

CREATE TABLE item (
    i_id    INTEGER PRIMARY KEY,
    i_im_id INTEGER NOT NULL,
    i_name  VARCHAR(24) NOT NULL,
    i_price NUMERIC(5, 2) NOT NULL,
    i_data  VARCHAR(50) NOT NULL
);

CREATE TABLE stock (
    s_w_id       INTEGER NOT NULL,
    s_i_id       INTEGER NOT NULL,
    s_quantity   INTEGER NOT NULL,
    s_dist_01    VARCHAR(24) NOT NULL,
    s_dist_02    VARCHAR(24) NOT NULL,
    s_ytd        INTEGER NOT NULL,
    s_order_cnt  INTEGER NOT NULL,
    s_remote_cnt INTEGER NOT NULL,
    s_data       VARCHAR(50) NOT NULL,
    PRIMARY KEY (s_w_id, s_i_id)
);

CREATE TABLE orders (
    o_w_id       INTEGER NOT NULL,
    o_d_id       INTEGER NOT NULL,
    o_id         INTEGER NOT NULL,
    o_c_id       INTEGER NOT NULL,
    o_entry_d    TIMESTAMP NOT NULL,
    o_carrier_id INTEGER,
    o_ol_cnt     INTEGER NOT NULL,
    o_all_local  INTEGER NOT NULL,
    PRIMARY KEY (o_w_id, o_d_id, o_id)
);

CREATE TABLE new_order (
    no_w_id INTEGER NOT NULL,
    no_d_id INTEGER NOT NULL,
    no_o_id INTEGER NOT NULL,
    PRIMARY KEY (no_w_id, no_d_id, no_o_id)
);

CREATE TABLE order_line (
    ol_w_id        INTEGER NOT NULL,
    ol_d_id        INTEGER NOT NULL,
    ol_o_id        INTEGER NOT NULL,
    ol_number      INTEGER NOT NULL,
    ol_i_id        INTEGER NOT NULL,
    ol_supply_w_id INTEGER NOT NULL,
    ol_delivery_d  TIMESTAMP,
    ol_quantity    INTEGER NOT NULL,
    ol_amount      NUMERIC(6, 2) NOT NULL,
    ol_dist_info   VARCHAR(24) NOT NULL,
    PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number)
);
"""


def build_seed_sql(warehouses: int, items: int, cust_per_dist: int, orders_per_dist: int, suppliers: int) -> str:
    return f"""
INSERT INTO region VALUES
  (0, 'AFRICA', 'lar deposits. blithely final packages cajole'),
  (1, 'AMERICA', 'hs use ironic, even requests'),
  (2, 'ASIA', 'ges. thinly even pinto beans ca'),
  (3, 'EUROPE', 'ly final courts cajole furiously final excuse'),
  (4, 'MIDDLE EAST', 'uickly special accounts cajole carefully blithely');

INSERT INTO nation (n_nationkey, n_code, n_name, n_regionkey, n_comment) VALUES
  (0,  'A', 'ALGERIA',        0, 'haggle carefully'),
  (1,  'B', 'ARGENTINA',      1, 'al foxes promise slyly'),
  (2,  'C', 'BRAZIL',         1, 'y alongside of the pending deposits'),
  (3,  'D', 'CANADA',         1, 'eas hang ironic, silent packages'),
  (4,  'E', 'EGYPT',          4, 'y above the carefully unusual theodolites'),
  (5,  'F', 'ETHIOPIA',       0, 'ven packages wake quickly'),
  (6,  'G', 'FRANCE',         3, 'refully final requests'),
  (7,  'H', 'GERMANY',        3, 'l platelets. regular accounts x-ray'),
  (8,  'I', 'INDIA',          2, 'ss excuses cajole slyly across the packages'),
  (9,  'J', 'INDONESIA',      2, 'slyly express asymptotes'),
  (10, 'K', 'IRAN',           4, 'efully alongside of the slyly final dependencies'),
  (11, 'L', 'IRAQ',           4, 'nic deposits boost atop the quickly final requests'),
  (12, 'M', 'JAPAN',          2, 'ously. final, express gifts cajole'),
  (13, 'N', 'JORDAN',         4, 'ic deposits are blithely about the carefully regular'),
  (14, 'O', 'KENYA',          0, 'pending excuses haggle furiously deposits'),
  (15, 'P', 'MOROCCO',        0, 'rns. blithely bold courts among the closely regular'),
  (16, 'Q', 'MOZAMBIQUE',     0, 's. ironic, unusual asymptotes wake blithely'),
  (17, 'R', 'PERU',           1, 'platelets. blithely pending dependencies'),
  (18, 'S', 'CHINA',          2, 'c dependencies. furiously express notornis'),
  (19, 'T', 'ROMANIA',        3, 'ular asymptotes are about the furious multipliers'),
  (20, 'U', 'SAUDI ARABIA',   4, 'ts. silent requests haggle'),
  (21, 'V', 'VIETNAM',        2, 'hely enticingly express accounts'),
  (22, 'W', 'RUSSIA',         3, 'requests against the platelets use never'),
  (23, 'X', 'UNITED KINGDOM', 3, 'eans boost carefully special requests'),
  (24, 'Y', 'UNITED STATES',  1, 'y final packages. slow foxes cajole');

INSERT INTO supplier (su_suppkey, su_name, su_address, su_nationkey, su_phone, su_acctbal, su_comment)
SELECT
    s,
    'Supplier#' || lpad(s::text, 9, '0'),
    'Addr ' || s || ' Industrial Way',
    (s * 7) % 25,
    lpad(((s % 30) + 10)::text, 2, '0') || '-' || lpad(((s * 13) % 900 + 100)::text, 3, '0') || '-' || lpad(((s * 29) % 9000 + 1000)::text, 4, '0'),
    round((((s * 37) % 10000) - 500)::numeric / 10.0, 2),
    CASE WHEN s % 20 = 0 THEN 'Customer Complaints ' || s ELSE 'regular supplier ' || s END
FROM generate_series(1, {suppliers}) AS s;

INSERT INTO warehouse (w_id, w_name, w_street_1, w_street_2, w_city, w_state, w_zip, w_tax, w_ytd)
SELECT
    w,
    'WH-' || w,
    'Street 1 #' || w,
    'Suite ' || w,
    'City-' || w,
    chr(65 + ((w - 1) % 25)) || 'A',
    lpad((10000 + w)::text, 5, '0') || '1111',
    round((0.05 + ((w % 15)::numeric / 100.0)), 4),
    300000.00
FROM generate_series(1, {warehouses}) AS w;

INSERT INTO district (d_w_id, d_id, d_name, d_street_1, d_street_2, d_city, d_state, d_zip, d_tax, d_ytd, d_next_o_id)
SELECT
    w,
    d,
    'DIST-' || w || '-' || d,
    'DistSt ' || d,
    'Unit ' || w,
    'City-' || d,
    chr(65 + ((w * 10 + d) % 25)) || 'B',
    lpad((20000 + d)::text, 5, '0') || '1111',
    round((0.05 + ((d % 10)::numeric / 100.0)), 4),
    30000.00,
    {orders_per_dist + 1}
FROM generate_series(1, {warehouses}) AS w
CROSS JOIN generate_series(1, 10) AS d;

INSERT INTO item (i_id, i_im_id, i_name, i_price, i_data)
SELECT
    i,
    (i * 17) % 10000 + 1,
    'Item-' || lpad(i::text, 6, '0'),
    round((1.00 + ((i * 73) % 9900)::numeric / 100.0), 2),
    CASE
        WHEN i % 10 = 0 THEN 'brand' || (i % 5) || ' original PR'
        WHEN i % 7 = 0  THEN 'promo' || (i % 5) || ' special b'
        ELSE 'item-data-' || (i % 50) || CASE WHEN i % 3 = 0 THEN 'a' ELSE 'c' END
    END
FROM generate_series(1, {items}) AS i;

INSERT INTO stock (s_w_id, s_i_id, s_quantity, s_dist_01, s_dist_02, s_ytd, s_order_cnt, s_remote_cnt, s_data)
SELECT
    w,
    i,
    10 + ((w * 31 + i * 17) % 91),
    'dist01-' || lpad(i::text, 6, '0'),
    'dist02-' || lpad(i::text, 6, '0'),
    (i * 3) % 50,
    (i * 7) % 20,
    CASE WHEN i % 25 = 0 THEN 1 ELSE 0 END,
    CASE WHEN (w + i) % 10 = 0 THEN 'ORIGINAL stock ' || i ELSE 'stock-data-' || (i % 40) END
FROM generate_series(1, {warehouses}) AS w
CROSS JOIN generate_series(1, {items}) AS i;

INSERT INTO customer (
    c_w_id, c_d_id, c_id, c_first, c_middle, c_last, c_street_1, c_street_2,
    c_city, c_state, c_zip, c_phone, c_since, c_credit, c_credit_lim, c_discount,
    c_balance, c_ytd_payment, c_payment_cnt, c_delivery_cnt, c_data
)
SELECT
    w,
    d,
    c,
    'First-' || c,
    'OE',
    CASE (c % 5)
        WHEN 0 THEN 'BARBARBAR'
        WHEN 1 THEN 'OUGHTABLE'
        WHEN 2 THEN 'PRIESEING'
        WHEN 3 THEN 'ANTIATION'
        ELSE 'CALLYEING'
    END,
    'CustSt ' || c,
    'Apt ' || d,
    'City-' || ((c + d) % 20),
    chr(65 + ((w + d + c) % 25)) || chr(65 + (c % 26)),
    lpad(((c * 19) % 90000 + 10000)::text, 5, '0') || '1111',
    lpad(((c % 7) + 1)::text, 1, '0') || lpad(((c * 13) % 90000000 + 10000000)::text, 8, '0') || '1234567',
    TIMESTAMP '2025-01-01 00:00:00' + ((c % 365) * INTERVAL '1 day'),
    CASE WHEN c % 10 = 0 THEN 'BC' ELSE 'GC' END,
    50000.00,
    round(((c % 50)::numeric / 100.0), 4),
    round((((c * 23) % 2000) - 500)::numeric / 10.0, 2),
    10.00,
    1,
    0,
    'customer history data ' || w || '-' || d || '-' || c
FROM generate_series(1, {warehouses}) AS w
CROSS JOIN generate_series(1, 10) AS d
CROSS JOIN generate_series(1, {cust_per_dist}) AS c;

INSERT INTO history (h_c_id, h_c_d_id, h_c_w_id, h_d_id, h_w_id, h_date, h_amount, h_data)
SELECT
    c, d, w, d, w,
    TIMESTAMP '2026-01-01 00:00:00' + ((c % 300) * INTERVAL '1 hour'),
    10.00,
    'init-payment-' || w || '-' || d
FROM generate_series(1, {warehouses}) AS w
CROSS JOIN generate_series(1, 10) AS d
CROSS JOIN generate_series(1, {cust_per_dist}) AS c;

INSERT INTO orders (o_w_id, o_d_id, o_id, o_c_id, o_entry_d, o_carrier_id, o_ol_cnt, o_all_local)
SELECT
    w,
    d,
    o,
    ((o * 13 + d * 7) % {max(1, int(cust_per_dist * 0.85))}) + 1,
    TIMESTAMP '2025-06-01 00:00:00' + (((o * 17 + d * 5) % 450) * INTERVAL '1 day'),
    CASE WHEN o <= {int(orders_per_dist * 0.7)} THEN ((o % 10) + 1) ELSE NULL END,
    5 + (o % 6),
    CASE WHEN o % 10 = 0 THEN 0 ELSE 1 END
FROM generate_series(1, {warehouses}) AS w
CROSS JOIN generate_series(1, 10) AS d
CROSS JOIN generate_series(1, {orders_per_dist}) AS o;

INSERT INTO new_order (no_w_id, no_d_id, no_o_id)
SELECT o_w_id, o_d_id, o_id
FROM orders
WHERE o_carrier_id IS NULL;

INSERT INTO order_line (
    ol_w_id, ol_d_id, ol_o_id, ol_number, ol_i_id, ol_supply_w_id,
    ol_delivery_d, ol_quantity, ol_amount, ol_dist_info
)
SELECT
    o.o_w_id,
    o.o_d_id,
    o.o_id,
    n,
    ((o.o_id * 37 + n * 19 + o.o_d_id * 11) % {items}) + 1,
    CASE WHEN o.o_all_local = 0 AND n = 1 AND {warehouses} > 1
         THEN (o.o_w_id % {warehouses}) + 1 ELSE o.o_w_id END,
    CASE WHEN o.o_carrier_id IS NOT NULL
         THEN o.o_entry_d + ((n % 15) * INTERVAL '1 day') ELSE NULL END,
    1 + ((o.o_id + n * 3) % 24),
    round((((o.o_id * 17 + n * 41) % 9000) + 100)::numeric / 100.0, 2),
    'ol-dist-' || lpad(n::text, 2, '0')
FROM orders o
CROSS JOIN LATERAL generate_series(1, o.o_ol_cnt) AS n;

CREATE PUBLICATION tpcch_pub FOR TABLE
    region, nation, supplier, warehouse, district, customer,
    history, item, stock, orders, new_order, order_line;
"""


def build_pgbench_scripts(warehouses: int, items: int, cust_per_dist: int) -> dict[str, str]:
    new_order = f"""
\\set w_id random(1, {warehouses})
\\set d_id random(1, 10)
\\set c_id random(1, {cust_per_dist})
\\set i1 random(1, {items})
\\set i2 random(1, {items})
\\set i3 random(1, {items})
\\set q1 random(1, 10)
\\set q2 random(1, 10)
\\set q3 random(1, 10)
BEGIN;
UPDATE district SET d_next_o_id = d_next_o_id + 1 WHERE d_w_id = :w_id AND d_id = :d_id RETURNING d_next_o_id - 1 AS next_oid \\gset
INSERT INTO orders (o_w_id, o_d_id, o_id, o_c_id, o_entry_d, o_carrier_id, o_ol_cnt, o_all_local)
VALUES (:w_id, :d_id, :next_oid, :c_id, TIMESTAMP '2026-12-14 12:00:00', NULL, 3, 1);
INSERT INTO new_order (no_w_id, no_d_id, no_o_id) VALUES (:w_id, :d_id, :next_oid);
UPDATE stock SET s_quantity = CASE WHEN s_quantity > :q1 + 10 THEN s_quantity - :q1 ELSE s_quantity + 91 - :q1 END,
    s_ytd = s_ytd + :q1, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = :w_id AND s_i_id = :i1;
UPDATE stock SET s_quantity = CASE WHEN s_quantity > :q2 + 10 THEN s_quantity - :q2 ELSE s_quantity + 91 - :q2 END,
    s_ytd = s_ytd + :q2, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = :w_id AND s_i_id = :i2;
UPDATE stock SET s_quantity = CASE WHEN s_quantity > :q3 + 10 THEN s_quantity - :q3 ELSE s_quantity + 91 - :q3 END,
    s_ytd = s_ytd + :q3, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = :w_id AND s_i_id = :i3;
INSERT INTO order_line (ol_w_id, ol_d_id, ol_o_id, ol_number, ol_i_id, ol_supply_w_id, ol_delivery_d, ol_quantity, ol_amount, ol_dist_info)
VALUES
    (:w_id, :d_id, :next_oid, 1, :i1, :w_id, NULL, :q1, round((:q1 * 12.50)::numeric, 2), 'ol-new-01'),
    (:w_id, :d_id, :next_oid, 2, :i2, :w_id, NULL, :q2, round((:q2 * 18.75)::numeric, 2), 'ol-new-02'),
    (:w_id, :d_id, :next_oid, 3, :i3, :w_id, NULL, :q3, round((:q3 * 9.25)::numeric, 2), 'ol-new-03');
COMMIT;
"""
    payment = f"""
\\set w_id random(1, {warehouses})
\\set d_id random(1, 10)
\\set c_id random(1, {cust_per_dist})
\\set amt random(10, 500)
BEGIN;
UPDATE warehouse SET w_ytd = w_ytd + :amt WHERE w_id = :w_id;
UPDATE district SET d_ytd = d_ytd + :amt WHERE d_w_id = :w_id AND d_id = :d_id;
UPDATE customer
   SET c_balance = c_balance - :amt,
       c_ytd_payment = c_ytd_payment + :amt,
       c_payment_cnt = c_payment_cnt + 1
 WHERE c_w_id = :w_id AND c_d_id = :d_id AND c_id = :c_id;
INSERT INTO history (h_c_id, h_c_d_id, h_c_w_id, h_d_id, h_w_id, h_date, h_amount, h_data)
VALUES (:c_id, :d_id, :w_id, :d_id, :w_id, TIMESTAMP '2026-12-14 12:30:00', :amt, 'live-payment');
COMMIT;
"""
    delivery = f"""
\\set w_id random(1, {warehouses})
\\set d_id random(1, 10)
\\set carrier random(1, 10)
BEGIN;
WITH picked AS (
    SELECT no_w_id, no_d_id, no_o_id
      FROM new_order
     WHERE no_w_id = :w_id AND no_d_id = :d_id
     ORDER BY no_o_id ASC
     LIMIT 1
     FOR UPDATE SKIP LOCKED
),
del AS (
    DELETE FROM new_order n
     USING picked p
     WHERE n.no_w_id = p.no_w_id AND n.no_d_id = p.no_d_id AND n.no_o_id = p.no_o_id
    RETURNING p.no_w_id, p.no_d_id, p.no_o_id
),
upd_o AS (
    UPDATE orders o
       SET o_carrier_id = :carrier
      FROM del d
     WHERE o.o_w_id = d.no_w_id AND o.o_d_id = d.no_d_id AND o.o_id = d.no_o_id
    RETURNING o.o_w_id, o.o_d_id, o.o_id, o.o_c_id
),
upd_ol AS (
    UPDATE order_line ol
       SET ol_delivery_d = TIMESTAMP '2026-12-14 13:00:00'
      FROM upd_o u
     WHERE ol.ol_w_id = u.o_w_id AND ol.ol_d_id = u.o_d_id AND ol.ol_o_id = u.o_id
    RETURNING ol.ol_w_id, ol.ol_d_id, ol.ol_o_id, ol.ol_amount
),
totals AS (
    SELECT u.o_w_id, u.o_d_id, u.o_c_id, COALESCE(SUM(ol.ol_amount), 0) AS sum_amt
      FROM upd_o u
      LEFT JOIN upd_ol ol ON ol.ol_w_id = u.o_w_id AND ol.ol_d_id = u.o_d_id AND ol.ol_o_id = u.o_id
     GROUP BY u.o_w_id, u.o_d_id, u.o_c_id
)
UPDATE customer c
   SET c_balance = c_balance + t.sum_amt,
       c_delivery_cnt = c_delivery_cnt + 1
  FROM totals t
 WHERE c.c_w_id = t.o_w_id AND c.c_d_id = t.o_d_id AND c.c_id = t.o_c_id;
COMMIT;
"""
    return {"new_order.sql": new_order, "payment.sql": payment, "delivery.sql": delivery}


def build_tpcch_queries(suppliers: int) -> list[tuple[str, str]]:
    sup_expr = f"((s_w_id * s_i_id) % {suppliers}) + 1"
    return [
        ("Q01", """
SELECT ol_number,
       SUM(ol_quantity) AS sum_qty,
       ROUND(SUM(ol_amount), 2) AS sum_amount,
       ROUND(AVG(ol_quantity), 4) AS avg_qty,
       ROUND(AVG(ol_amount), 4) AS avg_amount,
       COUNT(*) AS count_order
FROM order_line
WHERE ol_delivery_d > TIMESTAMP '2025-07-01 00:00:00'
GROUP BY ol_number
ORDER BY ol_number
"""),
        ("Q02", f"""
SELECT su_suppkey, su_name, n_name, i_id, i_name, su_address, su_phone, su_comment
FROM item, supplier, stock, nation, region,
     (SELECT s_i_id AS m_i_id, MIN(s_quantity) AS m_s_quantity
      FROM stock, supplier, nation, region
      WHERE {sup_expr} = su_suppkey
        AND su_nationkey = n_nationkey
        AND n_regionkey = r_regionkey
        AND r_name LIKE 'EUROP%'
      GROUP BY s_i_id) m
WHERE i_id = s_i_id
  AND {sup_expr} = su_suppkey
  AND su_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND i_data LIKE '%b'
  AND r_name LIKE 'EUROP%'
  AND i_id = m_i_id
  AND s_quantity = m_s_quantity
ORDER BY n_name, su_name, i_id
LIMIT 20
"""),
        ("Q03", """
SELECT ol_o_id, ol_w_id, ol_d_id,
       ROUND(SUM(ol_amount), 2) AS revenue,
       o_entry_d
FROM customer, new_order, orders, order_line
WHERE c_state LIKE 'A%'
  AND c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND no_w_id = o_w_id
  AND no_d_id = o_d_id
  AND no_o_id = o_id
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND o_entry_d > TIMESTAMP '2025-06-01 00:00:00'
GROUP BY ol_o_id, ol_w_id, ol_d_id, o_entry_d
ORDER BY revenue DESC, o_entry_d, ol_w_id, ol_d_id, ol_o_id
LIMIT 20
"""),
        ("Q04", """
SELECT o_ol_cnt, COUNT(*) AS order_count
FROM orders
WHERE o_entry_d >= TIMESTAMP '2025-06-01 00:00:00'
  AND o_entry_d < TIMESTAMP '2027-01-01 00:00:00'
  AND EXISTS (
      SELECT 1 FROM order_line
      WHERE o_id = ol_o_id
        AND o_w_id = ol_w_id
        AND o_d_id = ol_d_id
        AND ol_delivery_d >= o_entry_d
  )
GROUP BY o_ol_cnt
ORDER BY o_ol_cnt
"""),
        ("Q05", f"""
SELECT n_name, ROUND(SUM(ol_amount), 2) AS revenue
FROM customer, orders, order_line, stock, supplier, nation, region
WHERE c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND ol_o_id = o_id
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_w_id = s_w_id
  AND ol_i_id = s_i_id
  AND {sup_expr} = su_suppkey
  AND substr(c_state, 1, 1) = n_code
  AND su_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'EUROPE'
  AND o_entry_d >= TIMESTAMP '2025-06-01 00:00:00'
GROUP BY n_name
ORDER BY revenue DESC, n_name
"""),
        ("Q06", """
SELECT ROUND(SUM(ol_amount), 2) AS revenue
FROM order_line
WHERE ol_delivery_d >= TIMESTAMP '2025-06-01 00:00:00'
  AND ol_delivery_d < TIMESTAMP '2027-01-01 00:00:00'
  AND ol_quantity BETWEEN 1 AND 20
"""),
        ("Q07", f"""
SELECT su_nationkey AS supp_nation,
       substr(c_state, 1, 1) AS cust_nation,
       EXTRACT(YEAR FROM o_entry_d) AS l_year,
       ROUND(SUM(ol_amount), 2) AS revenue
FROM supplier, stock, order_line, orders, customer, nation n1, nation n2
WHERE ol_supply_w_id = s_w_id
  AND ol_i_id = s_i_id
  AND {sup_expr} = su_suppkey
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND su_nationkey = n1.n_nationkey
  AND substr(c_state, 1, 1) = n2.n_code
  AND ((n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
    OR (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY'))
  AND ol_delivery_d BETWEEN TIMESTAMP '2025-01-01 00:00:00' AND TIMESTAMP '2027-01-01 00:00:00'
GROUP BY su_nationkey, substr(c_state, 1, 1), EXTRACT(YEAR FROM o_entry_d)
ORDER BY supp_nation, cust_nation, l_year
"""),
        ("Q08", f"""
SELECT EXTRACT(YEAR FROM o_entry_d) AS l_year,
       ROUND(
           SUM(CASE WHEN n2.n_name = 'GERMANY' THEN ol_amount ELSE 0 END)
           / CASE WHEN SUM(ol_amount) = 0 THEN 1 ELSE SUM(ol_amount) END,
           4
       ) AS mkt_share
FROM item, supplier, stock, order_line, orders, customer, nation n1, nation n2, region
WHERE i_id = s_i_id
  AND ol_i_id = s_i_id
  AND ol_supply_w_id = s_w_id
  AND {sup_expr} = su_suppkey
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND substr(c_state, 1, 1) = n1.n_code
  AND n1.n_regionkey = r_regionkey
  AND ol_i_id < 2000
  AND r_name = 'EUROPE'
  AND su_nationkey = n2.n_nationkey
  AND o_entry_d BETWEEN TIMESTAMP '2025-01-01 00:00:00' AND TIMESTAMP '2027-01-01 00:00:00'
  AND i_data LIKE '%b'
GROUP BY EXTRACT(YEAR FROM o_entry_d)
ORDER BY l_year
"""),
        ("Q09", f"""
SELECT n_name,
       EXTRACT(YEAR FROM o_entry_d) AS l_year,
       ROUND(SUM(ol_amount), 2) AS sum_profit
FROM item, stock, supplier, order_line, orders, nation
WHERE ol_i_id = s_i_id
  AND ol_supply_w_id = s_w_id
  AND {sup_expr} = su_suppkey
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND ol_i_id = i_id
  AND su_nationkey = n_nationkey
  AND i_data LIKE '%PR'
GROUP BY n_name, EXTRACT(YEAR FROM o_entry_d)
ORDER BY n_name, l_year DESC
"""),
        ("Q10", """
SELECT c_id, c_last, ROUND(SUM(ol_amount), 2) AS revenue, c_city, c_phone, n_name
FROM customer, orders, order_line, nation
WHERE c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND o_entry_d >= TIMESTAMP '2025-06-01 00:00:00'
  AND o_entry_d <= ol_delivery_d
  AND substr(c_state, 1, 1) = n_code
GROUP BY c_id, c_last, c_city, c_phone, n_name
ORDER BY revenue DESC, c_id, c_city
LIMIT 20
"""),
        ("Q11", f"""
SELECT s_i_id, SUM(s_order_cnt) AS ordercount
FROM stock, supplier, nation
WHERE {sup_expr} = su_suppkey
  AND su_nationkey = n_nationkey
  AND n_name = 'GERMANY'
GROUP BY s_i_id
HAVING SUM(s_order_cnt) > (
    SELECT SUM(s_order_cnt) * 0.005
    FROM stock, supplier, nation
    WHERE {sup_expr} = su_suppkey
      AND su_nationkey = n_nationkey
      AND n_name = 'GERMANY'
)
ORDER BY ordercount DESC, s_i_id
LIMIT 20
"""),
        ("Q12", """
SELECT o_ol_cnt,
       SUM(CASE WHEN o_carrier_id = 1 OR o_carrier_id = 2 THEN 1 ELSE 0 END) AS high_line_count,
       SUM(CASE WHEN o_carrier_id <> 1 AND o_carrier_id <> 2 THEN 1 ELSE 0 END) AS low_line_count
FROM orders, order_line
WHERE ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
  AND o_entry_d <= ol_delivery_d
  AND ol_delivery_d < TIMESTAMP '2027-01-01 00:00:00'
GROUP BY o_ol_cnt
ORDER BY o_ol_cnt
"""),
        ("Q13", """
SELECT c_count, COUNT(*) AS custdist
FROM (
    SELECT c_id, c_w_id, c_d_id, COUNT(o_id) AS c_count
    FROM customer
    LEFT OUTER JOIN orders
      ON c_w_id = o_w_id AND c_d_id = o_d_id AND c_id = o_c_id AND o_carrier_id > 5
    GROUP BY c_id, c_w_id, c_d_id
) AS c_orders
GROUP BY c_count
ORDER BY custdist DESC, c_count DESC
"""),
        ("Q14", """
SELECT ROUND(
    100.00 * SUM(CASE WHEN i_data LIKE 'promo%' THEN ol_amount ELSE 0 END)
    / (1 + SUM(ol_amount)),
    4
) AS promo_revenue
FROM order_line, item
WHERE ol_i_id = i_id
  AND ol_delivery_d >= TIMESTAMP '2025-06-01 00:00:00'
  AND ol_delivery_d < TIMESTAMP '2027-01-01 00:00:00'
"""),
        ("Q15", f"""
WITH revenue AS (
    SELECT {sup_expr} AS supplier_no,
           ROUND(SUM(ol_amount), 2) AS total_revenue
    FROM order_line, stock
    WHERE ol_i_id = s_i_id
      AND ol_supply_w_id = s_w_id
      AND ol_delivery_d >= TIMESTAMP '2025-06-01 00:00:00'
    GROUP BY {sup_expr}
)
SELECT su_suppkey, su_name, su_address, su_phone, total_revenue
FROM supplier, revenue
WHERE su_suppkey = supplier_no
  AND total_revenue = (SELECT MAX(total_revenue) FROM revenue)
ORDER BY su_suppkey
"""),
        ("Q16", f"""
SELECT i_name,
       substr(i_data, 1, 5) AS brand,
       i_price,
       COUNT(DISTINCT ({sup_expr})) AS supplier_cnt
FROM stock, item
WHERE i_id = s_i_id
  AND i_data NOT LIKE 'promo%'
  AND ({sup_expr}) NOT IN (
      SELECT su_suppkey FROM supplier WHERE su_comment LIKE '%Complaints%'
  )
GROUP BY i_name, substr(i_data, 1, 5), i_price
ORDER BY supplier_cnt DESC, i_name
LIMIT 20
"""),
        ("Q17", """
-- Decimal multiplication preserves exact half-cent ties on every reader.
SELECT ROUND(SUM(ol_amount) * CAST(0.5 AS DECIMAL(2,1)), 2) AS avg_yearly
FROM order_line,
     (SELECT i_id, AVG(ol_quantity) AS a
      FROM item, order_line
      WHERE i_data LIKE '%b'
        AND ol_i_id = i_id
      GROUP BY i_id) t
WHERE ol_i_id = t.i_id
  AND ol_quantity < t.a
"""),
        ("Q18", """
SELECT c_last, c_id, o_id, o_entry_d, o_ol_cnt, ROUND(SUM(ol_amount), 2) AS total_amt
FROM customer, orders, order_line
WHERE c_id = o_c_id
  AND c_w_id = o_w_id
  AND c_d_id = o_d_id
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_o_id = o_id
GROUP BY o_id, o_w_id, o_d_id, c_id, c_last, o_entry_d, o_ol_cnt
HAVING SUM(ol_amount) > 250
ORDER BY total_amt DESC, o_entry_d, o_id, c_id
LIMIT 20
"""),
        ("Q19", """
SELECT ROUND(SUM(ol_amount), 2) AS revenue
FROM order_line, item
WHERE (
    ol_i_id = i_id
    AND i_data LIKE '%a'
    AND ol_quantity >= 1 AND ol_quantity <= 10
    AND i_price BETWEEN 1 AND 50
    AND ol_w_id IN (1, 2, 3)
) OR (
    ol_i_id = i_id
    AND i_data LIKE '%b'
    AND ol_quantity >= 1 AND ol_quantity <= 15
    AND i_price BETWEEN 1 AND 60
    AND ol_w_id IN (1, 2, 4)
) OR (
    ol_i_id = i_id
    AND i_data LIKE '%PR'
    AND ol_quantity >= 1 AND ol_quantity <= 20
    AND i_price BETWEEN 1 AND 80
    AND ol_w_id IN (1, 5, 3)
)
"""),
        ("Q20", f"""
SELECT su_name, su_address
FROM supplier, nation
WHERE su_suppkey IN (
    SELECT {sup_expr}
    FROM stock, order_line
    WHERE s_i_id IN (SELECT i_id FROM item WHERE i_data LIKE 'brand%')
      AND ol_i_id = s_i_id
      AND ol_delivery_d > TIMESTAMP '2025-06-01 00:00:00'
    GROUP BY s_i_id, s_w_id, s_quantity
    HAVING 2 * s_quantity > SUM(ol_quantity)
)
  AND su_nationkey = n_nationkey
  AND n_name = 'GERMANY'
ORDER BY su_name
LIMIT 20
"""),
        ("Q21", f"""
SELECT su_name, COUNT(*) AS numwait
FROM supplier, order_line l1, orders, stock, nation
WHERE ol_o_id = o_id
  AND ol_w_id = o_w_id
  AND ol_d_id = o_d_id
  AND ol_w_id = s_w_id
  AND ol_i_id = s_i_id
  AND {sup_expr} = su_suppkey
  AND l1.ol_delivery_d > o_entry_d
  AND NOT EXISTS (
      SELECT 1 FROM order_line l2
      WHERE l2.ol_o_id = l1.ol_o_id
        AND l2.ol_w_id = l1.ol_w_id
        AND l2.ol_d_id = l1.ol_d_id
        AND l2.ol_delivery_d > l1.ol_delivery_d
  )
  AND su_nationkey = n_nationkey
  AND n_name = 'GERMANY'
GROUP BY su_name
ORDER BY numwait DESC, su_name
LIMIT 20
"""),
        ("Q22", """
SELECT substr(c_state, 1, 1) AS country,
       COUNT(*) AS numcust,
       ROUND(SUM(c_balance), 2) AS totacctbal
FROM customer
WHERE substr(c_phone, 1, 1) IN ('1', '2', '3', '4', '5', '6', '7')
  AND c_balance > (
      SELECT AVG(c_balance)
      FROM customer
      WHERE c_balance > 0.00
        AND substr(c_phone, 1, 1) IN ('1', '2', '3', '4', '5', '6', '7')
  )
  AND NOT EXISTS (
      SELECT 1 FROM orders
      WHERE o_c_id = c_id AND o_w_id = c_w_id AND o_d_id = c_d_id
  )
GROUP BY substr(c_state, 1, 1)
ORDER BY country
"""),
    ]


def http_json(url: str, method: str = "GET", body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = Request(url, data=data, headers=headers, method=method)
    with urlopen(req, timeout=15) as r:
        raw = r.read()
        return json.loads(raw) if raw else {}


def wait_until(desc: str, fn, timeout: float = 90.0, proc=None, poll=0.25):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"{desc}: process exited early with code {proc.returncode}")
        try:
            res = fn()
            if res:
                return res
        except Exception as e:
            last_err = e
        time.sleep(poll)
    raise TimeoutError(f"timed out waiting for {desc}; last error: {last_err}")


# n = exact decimal, s = text or timestamp. Tag before rendering so
# client-specific NULL spellings can never collide with a real string.
TYPES = dict(zip((f"Q{i:02}" for i in range(1, 23)), (
    "nnnnnn", "nssnssss", "nnnns", "nn", "sn", "n", "nsnn", "nn", "snn",
    "nsnsss", "nn", "nnn", "nn", "n", "nsssn", "ssnn", "n", "snnsnn",
    "n", "ss", "sn", "snn",
), strict=True))


def projected_columns(name):
    return [f"v{i}" for i in range(len(TYPES[name]))]


def tagged_query(name, query):
    columns = projected_columns(name)
    projection = ", ".join(
        f"CASE WHEN {c} IS NULL THEN 'N' ELSE 'V' || CAST({c} AS VARCHAR) END AS {c}"
        for c in columns)
    return f"SELECT {projection} FROM ({query}) AS results({', '.join(columns)})"


def typed_rows(name, rows):
    def decode(cell, kind):
        if cell == "N":
            return None
        if not cell.startswith("V"):
            raise ValueError(f"untagged result from {name}")
        value = cell[1:]
        if kind == "s":
            return value
        number = Decimal(value)
        if not number.is_finite() or value.strip() != value or "_" in value:
            raise ValueError(f"invalid numeric result from {name}")
        return number
    return [[decode(cell, kind) for cell, kind in zip(row, TYPES[name], strict=True)]
            for row in rows]


def rows_equal(a, b, tol: float | None = 0.02) -> tuple[bool, str]:
    if len(a) != len(b):
        return False, f"row count mismatch: {len(a)} vs {len(b)}"
    for i, (ra, rb) in enumerate(zip(a, b)):
        if len(ra) != len(rb):
            return False, f"row {i} col count mismatch: {len(ra)} vs {len(rb)}"
        for j, (ca, cb) in enumerate(zip(ra, rb)):
            if ca == cb:
                continue
            if tol is None:
                return False, f"row {i} col {j} mismatch: {ca!r} vs {cb!r}"
            try:
                fa, fb = float(ca), float(cb)
                if math.isclose(fa, fb, rel_tol=1e-5, abs_tol=tol):
                    continue
            except Exception:
                pass
            return False, f"row {i} col {j} mismatch: {ca!r} vs {cb!r}"
    return True, "ok"


def psql_query(env: dict, sql_text: str) -> list[list[str]]:
    out = sp.check_output(
        ["psql", "-XAt", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-c", sql_text],
        env=env,
        text=True,
        stderr=sp.PIPE,
    )
    if not out.strip():
        return []
    return [line.split("\t") for line in out.rstrip("\n").split("\n")]


def duckdb_query(duckdb_bin: Path, env: dict, setup_sql: str, query_sql: str) -> tuple[list[list[str]], float]:
    full = f".output /dev/null\n{setup_sql}\n.output stdout\n{query_sql};\n"
    t0 = time.perf_counter()
    out = sp.check_output(
        [str(duckdb_bin), ":memory:", "-noheader", "-csv", "-separator", "\t"],
        env=env,
        input=full,
        text=True,
        stderr=sp.PIPE,
    )
    dt = time.perf_counter() - t0
    return list(csv.reader(io.StringIO(out), delimiter="\t", strict=True)), dt


def goose_rows(name, output):
    header = projected_columns(name)
    lines = output.splitlines()
    if not lines or lines[0].split("\t") != header:
        raise ValueError(f"invalid GooseDB header for {name}")
    rows = [line.split("\t") for line in lines[1:]]
    if any(len(row) != len(header) or row == header for row in rows):
        raise ValueError(f"invalid GooseDB row for {name}")
    return rows


def goose_query(name, goose_bin: Path, env: dict, goosefile: Path, schema_prefix: str, query_sql: str) -> tuple[list[list[str]], float]:
    # Rewrite bare table names using a view preamble or USE catalog.schema.
    full = f"USE {schema_prefix};\n{query_sql};"
    t0 = time.perf_counter()
    out = sp.check_output(
        [str(goose_bin), "sql", "--no-config", "-w", str(goosefile), "--format", "tsv", "-c", full],
        env=env,
        text=True,
        stderr=sp.PIPE,
    )
    dt = time.perf_counter() - t0
    return goose_rows(name, out), dt


def completed_transactions(output):
    counts = re.findall(r"^number of transactions actually processed:\s*(\d+)\s*$", output, re.M)
    failures = re.findall(r"^number of failed transactions:\s*(\d+)", output, re.M)
    if len(counts) != 1 or int(counts[0]) <= 0 or any(map(int, failures)):
        raise ValueError(f"incomplete pgbench workload: {output}")
    return int(counts[0])


def run_benchmark(args) -> dict:
    run_id = secrets.token_hex(4)
    pg_port = args.pg_port
    s1_port = args.s1_port
    rest_port = args.rest_port
    pg_name = f"postberg-tpcch-pg-{run_id}"
    rest_name = f"postberg-tpcch-rest-{run_id}"

    workdir = Path(tempfile.mkdtemp(prefix=f"postberg-tpcch-{run_id}-"))
    s1_root = workdir / "s1-bucket"
    s1_root.mkdir(parents=True)
    data_dir = workdir / "postberg-data"
    data_dir.mkdir(parents=True)

    pg_env = os.environ.copy()
    for k in ("http_proxy", "HTTP_PROXY", "https_proxy", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"):
        pg_env.pop(k, None)
    pg_env.update(
        PGHOST="127.0.0.1",
        PGPORT=str(pg_port),
        PGUSER="postgres",
        PGPASSWORD="postberg-local",
        PGDATABASE="postgres",
        AWS_ACCESS_KEY_ID="postberg",
        AWS_SECRET_ACCESS_KEY="postberg-local",
        AWS_REGION="us-east-1",
        NO_PROXY="localhost,127.0.0.1",
        no_proxy="localhost,127.0.0.1",
    )

    procs: list[sp.Popen] = []
    containers: list[str] = []

    def cleanup():
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except sp.TimeoutExpired:
                    p.kill()
        for cname in reversed(containers):
            sp.run(["docker", "rm", "-f", cname], stdout=sp.DEVNULL, stderr=sp.DEVNULL)
        if not args.keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)

    try:
        # 1. Start s1 S3 object store
        s1_log = open(workdir / "s1.log", "w")
        s1_cmd = [
            str(args.s1),
            "--root", str(s1_root),
            "--bucket", "warehouse",
            "--address", f"0.0.0.0:{s1_port}",
            "--profile", args.s1_profile,
        ]
        s1_proc = sp.Popen(s1_cmd, stdout=s1_log, stderr=sp.STDOUT)
        procs.append(s1_proc)
        wait_until("s1", lambda: http_json(f"http://127.0.0.1:{s1_port}/__stats"), proc=s1_proc)
        print(f"[1/6] s1 started on :{s1_port} (profile={args.s1_profile})", flush=True)

        # 2. Start PostgreSQL 16 container
        sp.check_call(
            [
                "docker", "run", "-d", "--name", pg_name,
                "-p", f"127.0.0.1:{pg_port}:5432",
                "-e", "POSTGRES_PASSWORD=postberg-local",
                args.pg_image,
                "postgres",
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=16",
                "-c", "max_wal_senders=16",
                "-c", "shared_buffers=256MB",
                "-c", "max_wal_size=2GB",
                "-c", "synchronous_commit=on",
            ],
            stdout=sp.DEVNULL,
        )
        containers.append(pg_name)
        wait_until("postgres", lambda: psql_query(pg_env, "SELECT 1") == [["1"]])
        print(f"[2/6] PostgreSQL container {pg_name} ready on :{pg_port}", flush=True)

        # 3. Start Iceberg REST fixture backed by s1
        sp.check_call(
            [
                "docker", "run", "-d", "--name", rest_name,
                "--add-host", "host.docker.internal:host-gateway",
                "-p", f"127.0.0.1:{rest_port}:8181",
                "-e", "CATALOG_WAREHOUSE=s3://warehouse/",
                "-e", "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
                "-e", f"CATALOG_S3_ENDPOINT=http://host.docker.internal:{s1_port}",
                "-e", "CATALOG_S3_PATH__STYLE__ACCESS=true",
                "-e", "AWS_ACCESS_KEY_ID=postberg",
                "-e", "AWS_SECRET_ACCESS_KEY=postberg-local",
                "-e", "AWS_REGION=us-east-1",
                "apache/iceberg-rest-fixture:latest",
            ],
            stdout=sp.DEVNULL,
        )
        containers.append(rest_name)
        rest_base = f"http://127.0.0.1:{rest_port}/v1"
        wait_until("iceberg-rest", lambda: http_json(f"{rest_base}/config"))
        try:
            http_json(f"{rest_base}/namespaces", method="POST", body={"namespace": ["tpcch"]})
        except HTTPError as e:
            if e.code != 409:
                raise
        print(f"[3/6] Iceberg REST catalog ready on :{rest_port} -> s1 :{s1_port}", flush=True)

        # 4. Load initial 12-table TPC-CH dataset in PostgreSQL
        t_load0 = time.perf_counter()
        sp.run(["psql", "-v", "ON_ERROR_STOP=1", "-q"], input=DDL_SQL, env=pg_env, text=True, check=True)
        seed_sql = build_seed_sql(
            args.warehouses, args.items, args.cust_per_dist, args.orders_per_dist, args.suppliers
        )
        sp.run(["psql", "-v", "ON_ERROR_STOP=1", "-q"], input=seed_sql, env=pg_env, text=True, check=True)
        init_rows = sum(int(psql_query(pg_env, f"SELECT count(*) FROM {t}")[0][0]) for t in TABLES)
        t_load = time.perf_counter() - t_load0
        print(f"[4/6] Loaded 12 TPC-CH tables ({init_rows:,} initial rows) in {t_load:.2f}s", flush=True)

        # 5. Launch postberg multi-table single-slot daemon
        cfg_path = workdir / "postberg-tpcch.toml"
        tables_toml = ", ".join(f'"{t}"' for t in TABLES)
        cfg_path.write_text(f"""directory = "{data_dir}"
spool_dir = "{data_dir}/spool"
allow_tmp_spool = true
checkpoint_location = "s3://warehouse/checkpoints/tpcch"
iceberg_version = {args.iceberg_version}
flush_interval_ms = {args.flush_interval_ms}
flush_max_events = {args.flush_max_events}
compaction_file_threshold = {args.compaction_threshold}

[source]
host = "127.0.0.1"
port = {pg_port}
user = "postgres"
database = "postgres"
slot = "postberg_tpcch"
publication = "tpcch_pub"
namespace = "public"
tables = [{tables_toml}]

[remote]
tables_url = "{rest_base}/namespaces/tpcch/tables"
location = "s3://warehouse/tpcch"
endpoint = "http://127.0.0.1:{s1_port}"
region = "us-east-1"

[retention]
retention_owner = "postberg"
exclusion = "inception_exclusion"
list_delete_granted = true
""")
        pb_log_path = workdir / "postberg.log"
        pb_log = open(pb_log_path, "w")
        t_snap0 = time.perf_counter()
        pb_proc = sp.Popen([str(args.postberg), "run", "--config", str(cfg_path)], env=pg_env, stdout=pb_log, stderr=sp.STDOUT)
        procs.append(pb_proc)

        def all_bootstrapped():
            for t in TABLES:
                meta = http_json(f"{rest_base}/namespaces/tpcch/tables/{t}")["metadata"]
                if not meta.get("snapshots"):
                    return False
            return True

        wait_until("postberg 12-table initial snapshot", all_bootstrapped, timeout=180.0, proc=pb_proc)
        t_snap = time.perf_counter() - t_snap0
        s1_after_snap = http_json(f"http://127.0.0.1:{s1_port}/__stats")
        print(
            f"[5/6] Postberg v{args.iceberg_version} initial 12-table snapshot committed in {t_snap:.2f}s "
            f"({init_rows / t_snap:,.0f} rows/s)",
            flush=True,
        )

        # 6. Run live TPC-C OLTP workload via pgbench while Postberg streams CDC!
        scripts = build_pgbench_scripts(args.warehouses, args.items, args.cust_per_dist)
        script_args = []
        weights = {"new_order.sql": 45, "payment.sql": 43, "delivery.sql": 12}
        for name, body in scripts.items():
            p = workdir / name
            p.write_text(body)
            script_args.extend(["-f", f"{p}@{weights[name]}"])

        t_oltp0 = time.perf_counter()
        pgbench_out = sp.check_output(
            [
                "pgbench", "-n",
                "-c", str(args.oltp_clients),
                "-j", str(min(args.oltp_clients, 4)),
                "-T", str(args.oltp_seconds),
                *script_args,
            ],
            env=pg_env,
            text=True,
            stderr=sp.STDOUT,
        )
        t_catch0 = time.perf_counter()
        t_oltp = t_catch0 - t_oltp0
        tx_count = completed_transactions(pgbench_out)

        # Measure exact catch-up lag after OLTP stops
        final_lsn = psql_query(pg_env, "SELECT pg_current_wal_lsn()::text")[0][0]
        wait_until(
            "postberg catch-up to final LSN",
            lambda: psql_query(
                pg_env,
                f"SELECT confirmed_flush_lsn >= pg_lsn('{final_lsn}') FROM pg_replication_slots WHERE slot_name='postberg_tpcch'",
            ) == [["t"]],
            timeout=120.0,
            poll=0.02,
            proc=pb_proc,
        )
        t_catch = time.perf_counter() - t_catch0

        # Stop postberg cleanly so S3 stats snapshot the write phase cleanly
        pb_proc.send_signal(signal.SIGTERM)
        pb_proc.wait(timeout=15)
        s1_after_oltp = http_json(f"http://127.0.0.1:{s1_port}/__stats")

        tps = tx_count / t_oltp if t_oltp > 0 else 0.0

        final_rows = {t: int(psql_query(pg_env, f"SELECT count(*) FROM {t}")[0][0]) for t in TABLES}
        total_final_rows = sum(final_rows.values())
        snap_counts = {}
        file_counts = {}
        for t in TABLES:
            meta = http_json(f"{rest_base}/namespaces/tpcch/tables/{t}")["metadata"]
            snap_counts[t] = len(meta.get("snapshots", []))
            cur = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
            file_counts[t] = int(cur["summary"].get("total-data-files", 0))

        print(
            f"[6/6] OLTP done: {tx_count:,} tx ({tps:.1f} TPS in {t_oltp:.2f}s), "
            f"Postberg catch-up lag: {t_catch:.3f}s, final rows: {total_final_rows:,}",
            flush=True,
        )

        # Build DuckDB view setup using live Iceberg metadata locations on s1
        duck_views = [
            "LOAD iceberg; LOAD httpfs;",
            f"CREATE SECRET s1_s3 (TYPE s3, KEY_ID 'postberg', SECRET 'postberg-local', REGION 'us-east-1', ENDPOINT '127.0.0.1:{s1_port}', URL_STYLE 'path', USE_SSL false);",
        ]
        for t in TABLES:
            loc = http_json(f"{rest_base}/namespaces/tpcch/tables/{t}")["metadata-location"]
            duck_views.append(f"CREATE VIEW {t} AS SELECT * FROM iceberg_scan('{loc}');")
        duck_setup = "\n".join(duck_views)

        # Build Goosefile pointing at Iceberg REST + s1
        goosefile = workdir / "Goosefile"
        goosefile.write_text(f"""secret s1_creds s3 {{
  region = "us-east-1"
  endpoint = "http://127.0.0.1:{s1_port}"
  url_style = "path"
  key_id = "postberg"
  secret = "postberg-local"
}}

mount lake iceberg_rest "http://127.0.0.1:{rest_port}" {{
  warehouse = "s3://warehouse/"
}}
""")

        # Run all 22 TPC-CH queries on PostgreSQL 16, DuckDB 2.0.1, and GooseDB
        queries = build_tpcch_queries(args.suppliers)
        query_results = []
        duck_pass = 0
        goose_pass = 0
        duck_total_s = 0.0
        goose_total_s = 0.0
        pg_total_s = 0.0

        s1_before_reads = http_json(f"http://127.0.0.1:{s1_port}/__stats")
        for qname, qsql in queries:
            qsql = tagged_query(qname, qsql)
            t0 = time.perf_counter()
            pg_rows = typed_rows(qname, psql_query(pg_env, qsql))
            pg_dt = time.perf_counter() - t0
            pg_total_s += pg_dt

            d_status, d_dt = "SKIP", 0.0
            if args.duckdb.exists():
                try:
                    d_rows, d_dt = duckdb_query(args.duckdb, pg_env, duck_setup, qsql)
                    ok, msg = rows_equal(pg_rows, typed_rows(qname, d_rows), None if args.max_lag_secs is not None else 0.02)
                    d_status = "PASS" if ok else f"DIFF({msg})"
                    if ok:
                        duck_pass += 1
                    duck_total_s += d_dt
                except Exception as e:
                    err_txt = getattr(e, "stderr", str(e)) or str(e)
                    first_line = next((l for l in err_txt.strip().splitlines() if l.strip()), err_txt)[:120]
                    d_status = f"ERR({first_line})"

            g_status, g_dt = "SKIP", 0.0
            if args.goose.exists():
                try:
                    g_rows, g_dt = goose_query(qname, args.goose, pg_env, goosefile, "lake.tpcch", qsql)
                    ok, msg = rows_equal(pg_rows, typed_rows(qname, g_rows), None if args.max_lag_secs is not None else 0.02)
                    g_status = "PASS" if ok else f"DIFF({msg})"
                    if ok:
                        goose_pass += 1
                    goose_total_s += g_dt
                except Exception as e:
                    err_txt = getattr(e, "stderr", str(e)) or str(e)
                    g_status = f"ERR({err_txt.strip().splitlines()[-1][:80]})"

            query_results.append({
                "query": qname,
                "rows": len(pg_rows),
                "pg_ms": round(pg_dt * 1000, 1),
                "duckdb": d_status,
                "duckdb_ms": round(d_dt * 1000, 1),
                "goose": g_status,
                "goose_ms": round(g_dt * 1000, 1),
            })
            print(
                f"  {qname}: rows={len(pg_rows):>4} | PG {pg_dt*1000:6.1f}ms | "
                f"DuckDB {d_status:<6} {d_dt*1000:6.1f}ms | GooseDB {g_status:<6} {g_dt*1000:6.1f}ms",
                flush=True,
            )

        s1_after_reads = http_json(f"http://127.0.0.1:{s1_port}/__stats")

        def diff_stats(a, b):
            out = {}
            ra = a.get("by_request_type", {})
            rb = b.get("by_request_type", {})
            for k in sorted(set(ra) | set(rb)):
                v = rb.get(k, {}).get("requests", 0) - ra.get(k, {}).get("requests", 0)
                if v:
                    out[k] = v
            out["body_bytes"] = b["by_prefix"]["body_bytes"] - a["by_prefix"]["body_bytes"]
            return out

        summary = {
            "iceberg_version": args.iceberg_version,
            "s1_profile": args.s1_profile,
            "warehouses": args.warehouses,
            "initial_rows": init_rows,
            "final_rows": total_final_rows,
            "snapshot_s": round(t_snap, 3),
            "oltp_tx": tx_count,
            "oltp_tps": round(tps, 1),
            "catchup_s": t_catch,
            "snapshots_per_table": snap_counts,
            "s1_snapshot_stats": diff_stats({"by_request_type": {}, "by_prefix": {"body_bytes": 0}}, s1_after_snap),
            "s1_oltp_stats": diff_stats(s1_after_snap, s1_after_oltp),
            "s1_read_stats": diff_stats(s1_before_reads, s1_after_reads),
            "duckdb_pass": f"{duck_pass}/22",
            "goose_pass": f"{goose_pass}/22",
            "pg_olap_total_s": round(pg_total_s, 3),
            "duckdb_olap_total_s": round(duck_total_s, 3),
            "goose_olap_total_s": round(goose_total_s, 3),
            "queries": query_results,
        }
        print("\n=== SUMMARY ===", flush=True)
        print(json.dumps(summary, indent=2), flush=True)
        return summary
    except Exception:
        log = workdir / "postberg.log"
        if log.exists():
            print(log.read_text()[-4096:], file=sys.stderr)
        raise
    finally:
        cleanup()


def release_gate(runs, limit):
    matches = sum(q.get(engine) == "PASS" for run in runs for q in run.get("queries", [])
                  for engine in ("duckdb", "goose"))
    lag = next((run.get("catchup_s") for run in runs if run.get("s1_profile") == "s3-standard"), None)
    complete = (len(runs) == 3 and {r.get("s1_profile") for r in runs} == {"zero", "s3-standard", "s3-express"}
                and all(type(r.get("oltp_tx")) is int and r["oltp_tx"] > 0
                        and len(r.get("queries", [])) == 22
                        and {q.get("query") for q in r["queries"]} == set(TYPES) for r in runs))
    return {"matches": f"{matches}/132", "s3_standard_lag_s": lag, "limit_s": limit,
            "passed": complete and matches == 132 and type(lag) in (float, int) and 0 <= lag < limit <= 2.0}


def main():
    p = argparse.ArgumentParser(description="Local S1 + PG16 + Postberg TPC-CH benchmark")
    p.add_argument("--iceberg-version", type=int, choices=[2, 3], default=3)
    p.add_argument("--s1-profile", default="zero", choices=["zero", "s3-standard", "s3-express"])
    p.add_argument("--warehouses", type=int, default=1)
    p.add_argument("--items", type=int, default=5000)
    p.add_argument("--cust-per-dist", type=int, default=300)
    p.add_argument("--orders-per-dist", type=int, default=300)
    p.add_argument("--suppliers", type=int, default=500)
    p.add_argument("--oltp-seconds", type=int, default=15)
    p.add_argument("--oltp-clients", type=int, default=8)
    p.add_argument("--flush-interval-ms", type=int, default=1000)
    p.add_argument("--flush-max-events", type=int, default=20000)
    p.add_argument("--compaction-threshold", type=int, default=16)
    p.add_argument("--pg-image", default="postgres:16.3-bullseye")
    p.add_argument("--pg-port", type=int, default=55486)
    p.add_argument("--s1-port", type=int, default=59185)
    p.add_argument("--rest-port", type=int, default=58186)
    p.add_argument("--postberg", type=Path, default=DEFAULT_POSTBERG)
    p.add_argument("--s1", type=Path, default=DEFAULT_S1)
    p.add_argument("--duckdb", type=Path, default=DEFAULT_DUCKDB)
    p.add_argument("--max-lag-secs", type=float, help="Run all three profiles with exact comparisons and enforce the s3-standard lag ceiling")
    p.add_argument("--goose", "--goose-bin", type=Path, default=DEFAULT_GOOSE)
    p.add_argument("--keep-workdir", action="store_true")
    args = p.parse_args()
    if args.max_lag_secs is not None:
        if not 0 < args.max_lag_secs <= 2.0:
            p.error("M2-A requires a lag threshold in (0, 2.0]")
        runs = []
        for profile in dict.fromkeys([args.s1_profile, "s3-standard", "zero", "s3-express"]):
            args.s1_profile = profile
            try:
                runs.append(run_benchmark(args))
            except Exception as exc:
                print(json.dumps({"profile": profile, "error": str(exc), "completed": runs}), flush=True)
                raise
        result = release_gate(runs, args.max_lag_secs)
        print(json.dumps(result), flush=True)
        sys.exit(0 if result["passed"] else 1)
    summary = run_benchmark(args)
    if summary["duckdb_pass"] != "22/22" or summary["goose_pass"] != "22/22":
        sys.exit(1)


if __name__ == "__main__":
    main()
