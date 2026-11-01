-- SaaS Stress Test Seed Data
-- Generated for: Autonomous Schema Drift & ETL Migration Engine
-- Tables: tenants, users
-- Subscriptions, events, invoices will be bootstrapped via live payload ingestion
-- Deliberate schema gaps present in both tables for drift testing
-- Gap types: type narrowing candidates, stale columns, absent drift fields

-- ============================================================
-- TABLE: tenants
-- Schema gaps:
--   Narrow: website_url VARCHAR(100) [should be TEXT],
--           employee_count INTEGER [should be BIGINT]
--   Stale:  internal_notes TEXT, legacy_crm_id VARCHAR(64)
--   Absent: stripe_customer_id, trial_ends_at, metadata JSONB
-- ============================================================

CREATE TABLE IF NOT EXISTS tenants (
    id                  BIGSERIAL PRIMARY KEY,
    ingested_at         TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    company_name        TEXT            NOT NULL,
    domain              TEXT            NOT NULL UNIQUE,
    billing_email       TEXT            NOT NULL,
    plan_tier           TEXT            NOT NULL DEFAULT 'starter',
    account_status      TEXT            NOT NULL DEFAULT 'active',
    website_url         VARCHAR(100),
    employee_count      INTEGER,
    country_code        TEXT,
    created_at          TIMESTAMPTZ     NOT NULL,
    updated_at          TIMESTAMPTZ     NOT NULL,
    internal_notes      TEXT,
    legacy_crm_id       VARCHAR(64)
);

INSERT INTO tenants (company_name, domain, billing_email, plan_tier, account_status, website_url, employee_count, country_code, created_at, updated_at, internal_notes, legacy_crm_id)
VALUES
    (
        'Stackline Analytics',
        'stacklineanalytics.example',
        'billing@stacklineanalytics.example',
        'enterprise',
        'active',
        'https://stacklineanalytics.example',
        840,
        'US',
        '2023-03-14 09:22:00+00',
        '2025-11-05 14:10:33+00',
        'Migrated from legacy plan in Q1 2024. Key account.',
        'CRM-00421'
    ),
    (
        'Loopkit',
        'loopkit.example',
        'finance@loopkit.example',
        'growth',
        'active',
        'https://loopkit.example',
        47,
        'CA',
        '2024-01-08 17:45:00+00',
        '2026-01-19 08:55:12+00',
        NULL,
        'CRM-01884'
    ),
    (
        'Ferrovane Systems GmbH',
        'ferrovane-systems.example',
        'accounts@ferrovane-systems.example',
        'starter',
        'trialing',
        'https://ferrovane-systems.example',
        12,
        'DE',
        '2025-09-01 11:00:00+00',
        '2025-09-01 11:00:00+00',
        'Trial extended once by support team.',
        NULL
    ),
    (
        'Meridian Health Tech',
        'meridianhealth.example',
        'billing@meridianhealth.example',
        'enterprise',
        'suspended',
        'https://meridianhealth.example/platform',
        2300,
        'US',
        '2022-07-20 13:30:00+00',
        '2026-02-28 16:40:00+00',
        'Suspended pending contract renewal. Do not deprovision.',
        'CRM-00089'
    ),
    (
        'Nuvostra',
        'nuvostra.example',
        'ops-billing@nuvostra.example',
        'growth',
        'active',
        'https://nuvostra.example',
        195,
        'GB',
        '2023-11-30 08:00:00+00',
        '2026-03-10 10:22:45+00',
        NULL,
        'CRM-00763'
    );


-- ============================================================
-- TABLE: users
-- Schema gaps:
--   Narrow: email VARCHAR(120) [should be TEXT or VARCHAR(320)],
--           login_count INTEGER [should be BIGINT]
--   Stale:  timezone_deprecated VARCHAR(64), temp_password_flag BOOLEAN
--   Absent: avatar_url, last_ip_address, mfa_enabled, preferences JSONB
-- ============================================================

CREATE TABLE IF NOT EXISTS users (
    id                      BIGSERIAL PRIMARY KEY,
    ingested_at             TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    tenant_id               BIGINT          NOT NULL,
    full_name               TEXT            NOT NULL,
    email                   VARCHAR(120)    NOT NULL UNIQUE,
    role                    TEXT            NOT NULL DEFAULT 'member',
    account_status          TEXT            NOT NULL DEFAULT 'active',
    email_verified          BOOLEAN         NOT NULL DEFAULT FALSE,
    login_count             INTEGER         NOT NULL DEFAULT 0,
    last_login_at           TIMESTAMPTZ,
    created_at              TIMESTAMPTZ     NOT NULL,
    updated_at              TIMESTAMPTZ     NOT NULL,
    timezone_deprecated     VARCHAR(64),
    temp_password_flag      BOOLEAN         NOT NULL DEFAULT FALSE
);

INSERT INTO users (tenant_id, full_name, email, role, account_status, email_verified, login_count, last_login_at, created_at, updated_at, timezone_deprecated, temp_password_flag)
VALUES
    -- Stackline Analytics (tenant 1) — 7 users
    (1, 'Priya Sundaram',       'p.sundaram@stacklineanalytics.example',  'owner',   'active',   TRUE,  1420, '2026-03-21 08:44:00+00', '2023-03-14 09:30:00+00', '2026-03-21 08:44:00+00', 'America/New_York', FALSE),
    (1, 'Jordan Metz',          'j.metz@stacklineanalytics.example',      'admin',   'active',   TRUE,  988,  '2026-03-20 17:12:00+00', '2023-04-02 10:00:00+00', '2026-03-20 17:12:00+00', 'America/Chicago',  FALSE),
    (1, 'Delia Okonkwo',        'd.okonkwo@stacklineanalytics.example',   'member',  'active',   TRUE,  542,  '2026-03-18 09:05:00+00', '2023-06-15 14:20:00+00', '2026-03-18 09:05:00+00', NULL,               FALSE),
    (1, 'Tomás Ríos',           't.rios@stacklineanalytics.example',      'member',  'active',   TRUE,  301,  '2026-02-28 13:30:00+00', '2023-09-01 08:00:00+00', '2026-02-28 13:30:00+00', 'America/Denver',   FALSE),
    (1, 'Heather Lin',          'h.lin@stacklineanalytics.example',       'billing', 'active',   TRUE,  88,   '2025-12-10 11:00:00+00', '2024-01-11 09:00:00+00', '2025-12-10 11:00:00+00', NULL,               FALSE),
    (1, 'Bastian Kreutz',       'b.kreutz@stacklineanalytics.example',    'viewer',  'inactive', FALSE, 4,    '2024-03-05 16:00:00+00', '2024-02-20 08:30:00+00', '2024-03-05 16:00:00+00', 'Europe/Berlin',    FALSE),
    (1, 'Anita Verma',          'a.verma@stacklineanalytics.example',     'member',  'active',   TRUE,  210,  '2026-03-15 10:22:00+00', '2024-06-01 10:00:00+00', '2026-03-15 10:22:00+00', NULL,               FALSE),

    -- Loopkit (tenant 2) — 6 users
    (2, 'Marcus Osei',          'marcus@loopkit.example',                'owner',   'active',   TRUE,  764,  '2026-03-21 07:55:00+00', '2024-01-08 18:00:00+00', '2026-03-21 07:55:00+00', 'America/Toronto',  FALSE),
    (2, 'Fiona Callahan',       'fiona@loopkit.example',                 'admin',   'active',   TRUE,  501,  '2026-03-19 14:30:00+00', '2024-01-09 09:00:00+00', '2026-03-19 14:30:00+00', 'America/Toronto',  FALSE),
    (2, 'Dev Patel',            'dev.patel@loopkit.example',             'member',  'active',   TRUE,  233,  '2026-03-10 11:11:00+00', '2024-03-14 08:00:00+00', '2026-03-10 11:11:00+00', NULL,               FALSE),
    (2, 'Kenji Watanabe',       'k.watanabe@loopkit.example',            'viewer',  'active',   TRUE,  45,   '2025-10-02 09:00:00+00', '2024-07-20 13:00:00+00', '2025-10-02 09:00:00+00', NULL,               FALSE),
    (2, 'Simone Brandt',        's.brandt@loopkit.example',              'member',  'inactive', FALSE, 2,    NULL,                     '2025-08-15 10:00:00+00', '2025-08-15 10:00:00+00', 'Europe/Berlin',    TRUE),
    (2, 'Rowan Blake',          'r.blake@loopkit.example',               'billing', 'active',   TRUE,  120,  '2026-01-14 15:40:00+00', '2024-05-01 09:00:00+00', '2026-01-14 15:40:00+00', NULL,               FALSE),

    -- Ferrovane Systems (tenant 3) — 3 users
    (3, 'Elke Hartmann',        'e.hartmann@ferrovane-systems.example',     'owner',   'active',   TRUE,  38,   '2026-03-20 08:10:00+00', '2025-09-01 11:15:00+00', '2026-03-20 08:10:00+00', 'Europe/Berlin',    FALSE),
    (3, 'Lars Neumann',         'l.neumann@ferrovane-systems.example',      'admin',   'active',   TRUE,  21,   '2026-03-17 14:00:00+00', '2025-09-05 09:30:00+00', '2026-03-17 14:00:00+00', 'Europe/Berlin',    FALSE),
    (3, 'Claudia Weiss',        'c.weiss@ferrovane-systems.example',        'member',  'active',   FALSE, 5,    '2025-11-10 10:00:00+00', '2025-09-10 12:00:00+00', '2025-11-10 10:00:00+00', NULL,               TRUE),

    -- Meridian Health Tech (tenant 4) — 4 users
    (4, 'Sandra Obi',           's.obi@meridianhealth.example',         'owner',   'suspended', TRUE,  3102, '2025-12-01 16:30:00+00', '2022-07-20 14:00:00+00', '2025-12-01 16:30:00+00', 'America/New_York', FALSE),
    (4, 'Victor Tran',          'v.tran@meridianhealth.example',        'admin',   'suspended', TRUE,  1875, '2025-12-01 16:00:00+00', '2022-08-10 09:00:00+00', '2025-12-01 16:00:00+00', 'America/Los_Angeles', FALSE),
    (4, 'Priscilla Dumas',      'p.dumas@meridianhealth.example',       'billing', 'suspended', TRUE,  440,  '2025-11-28 13:00:00+00', '2023-02-01 10:00:00+00', '2025-11-28 13:00:00+00', NULL,               FALSE),
    (4, 'Ahmed Siddiqui',       'a.siddiqui@meridianhealth.example',    'member',  'suspended', FALSE, 0,    NULL,                     '2025-10-15 08:00:00+00', '2025-10-15 08:00:00+00', NULL,               TRUE),

    -- Nuvostra (tenant 5) — 5 users
    (5, 'Charlotte Finch',      'c.finch@nuvostra.example',              'owner',   'active',   TRUE,  892,  '2026-03-21 09:01:00+00', '2023-11-30 08:30:00+00', '2026-03-21 09:01:00+00', 'Europe/London',    FALSE),
    (5, 'Idris Kamara',         'i.kamara@nuvostra.example',             'admin',   'active',   TRUE,  610,  '2026-03-20 11:45:00+00', '2023-12-05 10:00:00+00', '2026-03-20 11:45:00+00', 'Europe/London',    FALSE),
    (5, 'Yasmin Al-Rashid',     'y.alrashid@nuvostra.example',           'member',  'active',   TRUE,  377,  '2026-03-19 08:30:00+00', '2024-02-14 09:00:00+00', '2026-03-19 08:30:00+00', NULL,               FALSE),
    (5, 'Tom Buckley',          't.buckley@nuvostra.example',            'viewer',  'active',   TRUE,  58,   '2025-09-30 14:00:00+00', '2024-04-01 08:00:00+00', '2025-09-30 14:00:00+00', 'Europe/London',    FALSE),
    (5, 'Nadia Kowalski',       'n.kowalski@nuvostra.example',           'member',  'inactive', FALSE, 12,   '2025-04-10 10:30:00+00', '2024-03-20 11:00:00+00', '2025-04-10 10:30:00+00', NULL,               FALSE);
