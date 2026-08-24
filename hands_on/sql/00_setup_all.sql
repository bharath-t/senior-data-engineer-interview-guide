-- ============================================================
-- 00_setup_all.sql — combined schema + seed for DBeaver
-- Run this whole script once against your local Postgres.
-- Safe to re-run: it drops and recreates everything.
-- ============================================================

-- ---------- SCHEMA ----------
DROP TABLE IF EXISTS logins    CASCADE;
DROP TABLE IF EXISTS events    CASCADE;
DROP TABLE IF EXISTS orders    CASCADE;
DROP TABLE IF EXISTS users     CASCADE;
DROP TABLE IF EXISTS employees CASCADE;

CREATE TABLE users (
    id          SERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    email       TEXT        NOT NULL UNIQUE,
    country     TEXT        NOT NULL DEFAULT 'IN',
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE orders (
    id          SERIAL PRIMARY KEY,
    user_id     INT         NOT NULL REFERENCES users(id),
    amount      NUMERIC(12,2) NOT NULL,
    status      TEXT        NOT NULL DEFAULT 'completed',
    ordered_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE events (
    id          SERIAL PRIMARY KEY,
    user_id     INT         REFERENCES users(id),   -- nullable for anon
    event_type  TEXT        NOT NULL,
    event_date  DATE        NOT NULL,
    session_id  TEXT        NOT NULL
);

CREATE TABLE employees (
    id          SERIAL PRIMARY KEY,
    name        TEXT        NOT NULL,
    manager_id  INT         REFERENCES employees(id),
    department  TEXT        NOT NULL,
    salary      NUMERIC(10,2) NOT NULL
);

CREATE TABLE logins (
    id          SERIAL PRIMARY KEY,
    user_id     INT         NOT NULL REFERENCES users(id),
    login_at    TIMESTAMPTZ NOT NULL,
    ip_address  TEXT
);

CREATE INDEX idx_orders_user_id    ON orders(user_id);
CREATE INDEX idx_orders_ordered_at ON orders(ordered_at);
CREATE INDEX idx_events_user_id    ON events(user_id);
CREATE INDEX idx_events_date       ON events(event_date);
CREATE INDEX idx_logins_user_id    ON logins(user_id);
CREATE INDEX idx_logins_login_at   ON logins(login_at);

-- ---------- SEED ----------
INSERT INTO users (id, name, email, country, created_at) VALUES
  (1,  'Arjun Sharma',    'arjun@example.com',    'IN', '2024-01-05 09:00:00+05:30'),
  (2,  'Priya Reddy',     'priya@example.com',    'IN', '2024-01-12 10:30:00+05:30'),
  (3,  'Kiran Nair',      'kiran@example.com',    'IN', '2024-02-03 11:00:00+05:30'),
  (4,  'Sunita Rao',      'sunita@example.com',   'IN', '2024-02-18 08:45:00+05:30'),
  (5,  'Vikram Mehta',    'vikram@example.com',   'IN', '2024-03-01 14:00:00+05:30'),
  (6,  'Deepa Iyer',      'deepa@example.com',    'SG', '2024-03-10 16:00:00+05:30'),
  (7,  'Ravi Kumar',      'ravi@example.com',     'IN', '2024-01-20 07:00:00+05:30'),
  (8,  'Meena Das',       'meena@example.com',    'IN', '2024-02-25 09:15:00+05:30'),
  (9,  'Ajay Pillai',     'ajay@example.com',     'IN', '2024-03-15 10:00:00+05:30'),
  (10, 'Lata Joshi',      'lata@example.com',     'IN', '2024-04-01 11:00:00+05:30'),
  (11, 'Arjun Sharma',    'arjun2@example.com',   'IN', '2024-04-05 09:00:00+05:30'),
  (12, 'Ghost User',      'ghost@example.com',    'IN', '2024-04-10 00:00:00+05:30');
SELECT setval('users_id_seq', 12);

INSERT INTO employees (id, name, manager_id, department, salary) VALUES
  (1,  'CEO Ramesh',         NULL, 'Exec',        500000.00),
  (2,  'VP Ananya',          1,    'Engineering',  350000.00),
  (3,  'VP Girish',          1,    'Data',         330000.00),
  (4,  'Mgr Tanvi',          2,    'Engineering',  200000.00),
  (5,  'Mgr Suresh',         2,    'Engineering',  195000.00),
  (6,  'Mgr Divya',          3,    'Data',         190000.00),
  (7,  'Mgr Rohit',          3,    'Data',         185000.00),
  (8,  'IC Kavya',           4,    'Engineering',   85000.00),
  (9,  'IC Rahul',           4,    'Engineering',   85000.00),  -- tie with e8
  (10, 'IC Sanjay',          4,    'Engineering',   78000.00),
  (11, 'IC Pooja',           5,    'Engineering',   82000.00),
  (12, 'IC Bharat',          6,    'Data',          90000.00),
  (13, 'IC Swathi',          6,    'Data',          87000.00),
  (14, 'IC Nikhil',          7,    'Data',          76000.00),
  (15, 'IC Harini',          7,    'Data',          70000.00);
SELECT setval('employees_id_seq', 15);

INSERT INTO orders (id, user_id, amount, status, ordered_at) VALUES
  (1,  1, 1200.00, 'completed', '2024-01-10 10:00:00+05:30'),
  (2,  2, 4500.00, 'completed', '2024-01-15 11:00:00+05:30'),
  (3,  7, 3200.00, 'completed', '2024-01-22 14:00:00+05:30'),
  (4,  1, 800.00,  'cancelled', '2024-01-25 09:00:00+05:30'),
  (5,  1, 2100.00, 'completed', '2024-02-03 10:00:00+05:30'),
  (6,  2, 5000.00, 'completed', '2024-02-10 12:00:00+05:30'),
  (7,  3, 700.00,  'completed', '2024-02-14 15:00:00+05:30'),
  (8,  4, 9500.00, 'completed', '2024-02-20 16:00:00+05:30'),
  (9,  7, 1100.00, 'cancelled', '2024-02-28 10:00:00+05:30'),
  (10, 1, 3300.00, 'completed', '2024-03-05 09:00:00+05:30'),
  (11, 2, 2200.00, 'completed', '2024-03-12 11:00:00+05:30'),
  (12, 3, 4800.00, 'completed', '2024-03-18 13:00:00+05:30'),
  (13, 4, 6700.00, 'completed', '2024-03-22 14:00:00+05:30'),
  (14, 5, 1500.00, 'completed', '2024-03-25 10:00:00+05:30'),
  (15, 8, 2900.00, 'completed', '2024-03-28 16:00:00+05:30'),
  (16, 1, 4100.00, 'completed', '2024-04-02 10:00:00+05:30'),
  (17, 2, 3400.00, 'completed', '2024-04-08 12:00:00+05:30'),
  (18, 3, 1800.00, 'completed', '2024-04-14 14:00:00+05:30'),
  (19, 4, 7200.00, 'completed', '2024-04-20 10:00:00+05:30'),
  (20, 5, 900.00,  'returned',  '2024-04-22 09:00:00+05:30'),
  (21, 6, 12000.00,'completed', '2024-04-25 11:00:00+05:30'),
  (22, 9, 2500.00, 'completed', '2024-04-28 15:00:00+05:30'),
  (23, 1, 5500.00, 'completed', '2024-05-03 10:00:00+05:30'),
  (24, 2, 4200.00, 'completed', '2024-05-10 12:00:00+05:30'),
  (25, 3, 3100.00, 'completed', '2024-05-15 14:00:00+05:30'),
  (26, 4, 8800.00, 'completed', '2024-05-20 10:00:00+05:30'),
  (27, 5, 2200.00, 'completed', '2024-05-24 09:00:00+05:30'),
  (28, 6, 15000.00,'completed', '2024-05-27 11:00:00+05:30'),
  (29, 11, 50.00,  'completed', '2024-05-29 08:00:00+05:30'),
  (30, 11, 99999.00,'completed','2024-05-30 17:00:00+05:30');
SELECT setval('orders_id_seq', 30);

INSERT INTO events (id, user_id, event_type, event_date, session_id) VALUES
  (1,  1, 'page_view',    '2024-01-02', 'sess-a1'),
  (2,  1, 'add_to_cart',  '2024-01-02', 'sess-a1'),
  (3,  1, 'page_view',    '2024-01-03', 'sess-a2'),
  (4,  1, 'purchase',     '2024-01-04', 'sess-a3'),
  (5,  1, 'page_view',    '2024-01-05', 'sess-a4'),
  (6,  1, 'page_view',    '2024-01-06', 'sess-a5'),
  (7,  1, 'purchase',     '2024-01-09', 'sess-a6'),
  (8,  1, 'page_view',    '2024-01-10', 'sess-a7'),
  (9,  1, 'purchase',     '2024-01-11', 'sess-a8'),
  (10, 1, 'page_view',    '2024-01-12', 'sess-a9'),
  (11, 1, 'page_view',    '2024-01-13', 'sess-a10'),
  (12, 2, 'page_view',    '2024-01-15', 'sess-b1'),
  (13, 2, 'purchase',     '2024-01-16', 'sess-b1'),
  (14, 2, 'page_view',    '2024-01-20', 'sess-b2'),
  (15, 3, 'add_to_cart',  '2024-02-05', 'sess-c1'),
  (16, 3, 'add_to_cart',  '2024-02-05', 'sess-c1'),  -- exact dup of 15
  (17, 3, 'add_to_cart',  '2024-02-05', 'sess-c1'),  -- triple dup
  (18, 4, 'page_view',    '2024-02-10', 'sess-d1'),
  (19, 4, 'page_view',    '2024-02-11', 'sess-d2'),
  (20, 4, 'page_view',    '2024-02-12', 'sess-d3'),
  (21, 4, 'page_view',    '2024-02-13', 'sess-d4'),
  (22, 4, 'page_view',    '2024-02-15', 'sess-d5'),
  (23, 4, 'purchase',     '2024-02-16', 'sess-d6'),
  (24, NULL, 'page_view', '2024-02-20', 'sess-anon1'),
  (25, NULL, 'page_view', '2024-02-21', 'sess-anon2'),
  (26, NULL, 'add_to_cart','2024-02-22','sess-anon3'),
  (27, 5, 'page_view',    '2024-03-01', 'sess-e1'),
  (28, 5, 'purchase',     '2024-03-02', 'sess-e2'),
  (29, 5, 'purchase',     '2024-03-03', 'sess-e3'),
  (30, 6, 'page_view',    '2024-03-05', 'sess-f1'),
  (31, 6, 'add_to_cart',  '2024-03-05', 'sess-f1'),
  (32, 6, 'purchase',     '2024-03-06', 'sess-f2'),
  (33, 7, 'page_view',    '2024-01-21', 'sess-g1'),
  (34, 7, 'purchase',     '2024-02-01', 'sess-g2'),
  (35, 7, 'purchase',     '2024-03-10', 'sess-g3'),
  (36, 8, 'page_view',    '2024-02-26', 'sess-h1'),
  (37, 8, 'purchase',     '2024-03-28', 'sess-h2'),
  (38, 9, 'page_view',    '2024-04-01', 'sess-i1'),
  (39, 9, 'purchase',     '2024-04-28', 'sess-i2'),
  (40, 11,'page_view',    '2024-05-01', 'sess-j1');
SELECT setval('events_id_seq', 40);

INSERT INTO logins (id, user_id, login_at, ip_address) VALUES
  (1,  1, '2024-01-02 08:00:00+05:30', '10.0.0.1'),
  (2,  1, '2024-01-03 08:10:00+05:30', '10.0.0.1'),
  (3,  1, '2024-01-04 09:00:00+05:30', '10.0.0.2'),
  (4,  1, '2024-01-05 08:30:00+05:30', '10.0.0.1'),
  (5,  1, '2024-01-06 07:55:00+05:30', '10.0.0.1'),
  (6,  1, '2024-01-08 08:05:00+05:30', '10.0.0.3'),
  (7,  2, '2024-01-15 10:00:00+05:30', '10.0.1.1'),
  (8,  2, '2024-01-16 10:05:00+05:30', '10.0.1.1'),
  (9,  2, '2024-01-17 09:55:00+05:30', '10.0.1.2'),
  (10, 3, '2024-02-05 09:00:00+05:30', '192.168.1.1'),
  (11, 3, '2024-02-05 14:00:00+05:30', '192.168.1.1'),  -- same day
  (12, 3, '2024-02-06 10:00:00+05:30', '192.168.1.1'),
  (13, 3, '2024-02-07 11:00:00+05:30', '192.168.1.2'),
  (14, 4, '2024-02-10 08:00:00+05:30', '172.16.0.1'),
  (15, 4, '2024-02-11 08:00:00+05:30', '172.16.0.1'),
  (16, 4, '2024-02-12 08:00:00+05:30', '172.16.0.1'),
  (17, 4, '2024-02-13 08:00:00+05:30', '172.16.0.1'),
  (18, 4, '2024-02-14 08:00:00+05:30', '172.16.0.1'),
  (19, 5, '2024-03-01 10:00:00+05:30', '10.2.0.1'),
  (20, 6, '2024-03-05 11:00:00+05:30', '10.3.0.1'),
  (21, 6, '2024-03-10 11:00:00+05:30', '10.3.0.1'),
  (22, 1, '2024-04-01 09:00:00+05:30', '10.0.0.1'),
  (23, 2, '2024-04-01 09:20:00+05:30', '10.0.1.1'),  -- 20 min after user 1
  (24, 3, '2024-04-01 09:45:00+05:30', '10.0.2.1'),  -- 25 min after user 2
  (25, 4, '2024-04-01 11:00:00+05:30', '10.0.3.1');  -- >1h gap
SELECT setval('logins_id_seq', 25);

-- ---------- SANITY CHECK ----------
SELECT 'users' AS t, count(*) FROM users
UNION ALL SELECT 'orders',    count(*) FROM orders
UNION ALL SELECT 'events',    count(*) FROM events
UNION ALL SELECT 'employees', count(*) FROM employees
UNION ALL SELECT 'logins',    count(*) FROM logins;
