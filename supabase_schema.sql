-- =============================================================================
-- Conversion Pan-India Server — Idempotent Supabase PostgreSQL Schema
-- =============================================================================
-- Safe to re-run multiple times in Supabase SQL Editor.
-- RLS is enabled on all tables (service_role bypasses RLS automatically).
-- =============================================================================

CREATE TABLE IF NOT EXISTS e2e_ingest_runs (
    report_date DATE PRIMARY KEY,
    status TEXT,
    dc_view_rows INT,
    agent_view_rows INT,
    dexter_view_rows INT,
    task_per_1k_rows INT,
    dexter_task_per_1k_rows INT,
    dexter_cat3_rows INT,
    raw_data_rows INT,
    gsheet_url TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dc_hierarchy (
    source_dc TEXT PRIMARY KEY,
    region TEXT,
    city TEXT,
    al TEXT,
    cl TEXT,
    updated_at TIMESTAMPTZ DEFAULT now()
);

ALTER TABLE dc_hierarchy
    DROP COLUMN IF EXISTS gm,
    DROP COLUMN IF EXISTS cluster;

CREATE TABLE IF NOT EXISTS d1_dc_view (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    source_dc TEXT NOT NULL,
    l4d INT,
    stores INT,
    ofp INT,
    picked_up INT,
    ofd INT,
    success_del INT,
    productivity TEXT,
    ofd_cod INT,
    ofd_pp INT,
    cod_del_update INT,
    pp_del_update INT,
    succ_pickup_pct NUMERIC,
    succ_del_pct NUMERIC,
    cod_succ_del_pct NUMERIC,
    pp_succ_del_pct NUMERIC,
    UNIQUE (report_date, source_dc)
);

CREATE TABLE IF NOT EXISTS d1_agent_view (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    casper_fhr_id TEXT NOT NULL,
    agent_name TEXT,
    source_dc TEXT,
    ofp INT,
    ofd INT,
    del_update INT,
    picked_up INT,
    dc TEXT,
    rev_pct NUMERIC,
    fwd_pct NUMERIC,
    UNIQUE (report_date, casper_fhr_id, dc)
);

CREATE INDEX IF NOT EXISTS idx_d1_agent_view_date_casper
    ON d1_agent_view (report_date, casper_fhr_id);

CREATE INDEX IF NOT EXISTS idx_d1_agent_view_source_dc
    ON d1_agent_view (source_dc);

CREATE TABLE IF NOT EXISTS d1_dexter_view (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    source_dc TEXT,
    dc TEXT NOT NULL,
    l4d INT,
    stores INT,
    ofp INT,
    picked_up INT,
    ofd INT,
    success_del INT,
    productivity TEXT,
    UNIQUE (report_date, dc)
);

CREATE TABLE IF NOT EXISTS e2e_task_per_1k (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    source_dc TEXT NOT NULL,
    ofd INT,
    forward_task INT,
    fwd_task_per_1k NUMERIC,
    ofp INT,
    reverse_task INT,
    rev_task_per_1k NUMERIC,
    UNIQUE (report_date, source_dc)
);

CREATE TABLE IF NOT EXISTS e2e_dexter_task_per_1k (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    region TEXT,
    city TEXT,
    source_dc TEXT,
    dexter TEXT NOT NULL,
    ofd INT,
    forward_task INT,
    fwd_task_per_1k NUMERIC,
    ofp INT,
    reverse_task INT,
    rev_task_per_1k NUMERIC,
    data_status TEXT,
    UNIQUE (report_date, dexter)
);

CREATE INDEX IF NOT EXISTS idx_e2e_dexter_task_per_1k_date_dc
    ON e2e_dexter_task_per_1k (report_date, source_dc);

CREATE INDEX IF NOT EXISTS idx_e2e_dexter_task_per_1k_region_date
    ON e2e_dexter_task_per_1k (region, report_date);

CREATE TABLE IF NOT EXISTS e2e_dexter_category_3 (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    region TEXT,
    city TEXT,
    source_dc TEXT,
    dexter TEXT NOT NULL,
    category_3 TEXT NOT NULL,
    task_count INT NOT NULL,
    UNIQUE (report_date, dexter, category_3)
);

CREATE INDEX IF NOT EXISTS idx_e2e_dexter_category_3_date_dc
    ON e2e_dexter_category_3 (report_date, source_dc);

CREATE INDEX IF NOT EXISTS idx_e2e_dexter_category_3_cat_date
    ON e2e_dexter_category_3 (category_3, report_date);

CREATE TABLE IF NOT EXISTS e2e_raw_data (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    category_3 TEXT,
    t_created_date TEXT,
    leg_flag TEXT,
    rev_tracking_no TEXT,
    fwd_tracking_no TEXT,
    status_status TEXT,
    source_dc TEXT,
    region TEXT,
    city TEXT,
    al TEXT,
    cl TEXT,
    final_tracking_no TEXT,
    dexter TEXT,
    agent_name TEXT,
    casper_fhr_id TEXT
);

ALTER TABLE e2e_raw_data
    DROP COLUMN IF EXISTS manager,
    DROP COLUMN IF EXISTS gm,
    DROP COLUMN IF EXISTS cluster,
    DROP COLUMN IF EXISTS city_name_fk,
    DROP COLUMN IF EXISTS item_mrp_value,
    DROP COLUMN IF EXISTS cts_cohort,
    DROP COLUMN IF EXISTS fwd_agent_name,
    DROP COLUMN IF EXISTS fwd_agent_no,
    ADD COLUMN IF NOT EXISTS agent_name TEXT,
    ADD COLUMN IF NOT EXISTS casper_fhr_id TEXT;

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_agent_name
    ON e2e_raw_data (agent_name);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_casper_fhr_id
    ON e2e_raw_data (casper_fhr_id);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_report_date
    ON e2e_raw_data (report_date);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_final_tracking_no
    ON e2e_raw_data (final_tracking_no);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_dexter
    ON e2e_raw_data (dexter);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_source_dc
    ON e2e_raw_data (source_dc);

CREATE TABLE IF NOT EXISTS e2e_agent_tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    report_date DATE NOT NULL,
    casper_fhr_id TEXT NOT NULL,
    agent_name TEXT NOT NULL,
    source_dc TEXT NOT NULL,
    dc TEXT NOT NULL,
    forward_task INT NOT NULL DEFAULT 0,
    reverse_task INT NOT NULL DEFAULT 0,
    total_task INT NOT NULL DEFAULT 0,
    cat3_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (report_date, casper_fhr_id, agent_name, source_dc, dc)
);

CREATE INDEX IF NOT EXISTS idx_e2e_agent_tasks_date_source_dc
    ON e2e_agent_tasks (report_date, source_dc);

CREATE INDEX IF NOT EXISTS idx_e2e_agent_tasks_date_dc
    ON e2e_agent_tasks (report_date, dc);

CREATE INDEX IF NOT EXISTS idx_e2e_agent_tasks_casper
    ON e2e_agent_tasks (casper_fhr_id, report_date);

CREATE INDEX IF NOT EXISTS idx_e2e_agent_tasks_agent_name
    ON e2e_agent_tasks (agent_name);

CREATE TABLE IF NOT EXISTS dc_mapping (
    dc_code TEXT PRIMARY KEY,
    source_dc TEXT NOT NULL,
    mensa_al TEXT NOT NULL DEFAULT 'Unassigned',
    mensa_cl TEXT NOT NULL DEFAULT 'Unassigned',
    zone TEXT NOT NULL DEFAULT 'Unassigned',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dc_mapping_source_dc
    ON dc_mapping (source_dc);

CREATE TABLE IF NOT EXISTS fake_activations_audit (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_date DATE NOT NULL,
    casper_id TEXT NOT NULL,
    agent_name TEXT,
    source_dc TEXT,
    mini_dc TEXT,
    mensa_al TEXT,
    mensa_cl TEXT,
    zone TEXT,
    last_active_date TEXT,
    prev_active_date TEXT,
    inactive_range TEXT,
    idle_days INT NOT NULL DEFAULT 0,
    cat_code TEXT NOT NULL,
    cat_label TEXT NOT NULL,
    saved_at TEXT,
    UNIQUE (snapshot_date, casper_id)
);

CREATE INDEX IF NOT EXISTS idx_fake_activations_audit_date_cat
    ON fake_activations_audit (snapshot_date, cat_code);

CREATE TABLE IF NOT EXISTS l4d_agent_cache (
    casper_id TEXT PRIMARY KEY,
    agent_name TEXT,
    source_dc TEXT,
    mini_dc TEXT,
    last_active_date TEXT NOT NULL,
    prev_active_date TEXT,
    active_dates_csv TEXT NOT NULL,
    latest_d1_date TEXT NOT NULL,
    window_days INT NOT NULL DEFAULT 15,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_l4d_agent_cache_source_dc
    ON l4d_agent_cache (source_dc);

CREATE INDEX IF NOT EXISTS idx_l4d_agent_cache_last_active_date
    ON l4d_agent_cache (last_active_date);

CREATE TABLE IF NOT EXISTS agent_actions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    casper_fhr_id TEXT NOT NULL DEFAULT 'NA',
    agent_name TEXT NOT NULL,
    region TEXT NOT NULL DEFAULT 'Unassigned',
    cl TEXT NOT NULL DEFAULT 'Unassigned',
    al TEXT NOT NULL DEFAULT 'Unassigned',
    source_dc TEXT NOT NULL DEFAULT 'Unassigned',
    dc TEXT NOT NULL DEFAULT '',
    action_type TEXT NOT NULL CHECK (action_type IN ('trained', 'verbal_warning', 'written_warning', 'termination')),
    action_step INT NOT NULL DEFAULT 1,
    remark TEXT NOT NULL DEFAULT '',
    action_date DATE NOT NULL,
    week_key TEXT NOT NULL,
    week_label TEXT NOT NULL,
    week_fwd_tasks INT NOT NULL DEFAULT 0,
    week_rev_tasks INT NOT NULL DEFAULT 0,
    week_imd_count INT NOT NULL DEFAULT 0,
    week_pndwh_count INT NOT NULL DEFAULT 0,
    week_delayed_3bd_count INT NOT NULL DEFAULT 0,
    week_fwd_ei NUMERIC(10, 2),
    week_rev_ei NUMERIC(10, 2),
    taken_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_agent_actions_casper_name
    ON agent_actions (casper_fhr_id, agent_name);

CREATE INDEX IF NOT EXISTS idx_agent_actions_dc
    ON agent_actions (source_dc, dc);

CREATE INDEX IF NOT EXISTS idx_agent_actions_created
    ON agent_actions (created_at DESC);

-- Composite performance indexes
CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_date_dexter
    ON e2e_raw_data (report_date, dexter);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_date_source_dc
    ON e2e_raw_data (report_date, source_dc);

CREATE INDEX IF NOT EXISTS idx_e2e_raw_data_date_cat3
    ON e2e_raw_data (report_date, category_3);

CREATE INDEX IF NOT EXISTS idx_d1_agent_view_date_agent
    ON d1_agent_view (report_date, agent_name);

CREATE INDEX IF NOT EXISTS idx_e2e_agent_tasks_date_total
    ON e2e_agent_tasks (report_date, total_task DESC);

-- =============================================================================
-- Row Level Security (service_role key bypasses RLS automatically)
-- =============================================================================
ALTER TABLE e2e_ingest_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE dc_hierarchy ENABLE ROW LEVEL SECURITY;
ALTER TABLE d1_dc_view ENABLE ROW LEVEL SECURITY;
ALTER TABLE d1_agent_view ENABLE ROW LEVEL SECURITY;
ALTER TABLE d1_dexter_view ENABLE ROW LEVEL SECURITY;
ALTER TABLE e2e_task_per_1k ENABLE ROW LEVEL SECURITY;
ALTER TABLE e2e_dexter_task_per_1k ENABLE ROW LEVEL SECURITY;
ALTER TABLE e2e_dexter_category_3 ENABLE ROW LEVEL SECURITY;
ALTER TABLE e2e_raw_data ENABLE ROW LEVEL SECURITY;
ALTER TABLE e2e_agent_tasks ENABLE ROW LEVEL SECURITY;
ALTER TABLE dc_mapping ENABLE ROW LEVEL SECURITY;
ALTER TABLE fake_activations_audit ENABLE ROW LEVEL SECURITY;
ALTER TABLE l4d_agent_cache ENABLE ROW LEVEL SECURITY;
ALTER TABLE agent_actions ENABLE ROW LEVEL SECURITY;

-- =============================================================================
-- L4D Baseline RPC Function
-- =============================================================================
CREATE OR REPLACE FUNCTION get_l4d_baseline(p_days INT DEFAULT 15)
RETURNS TABLE (
    casper_id TEXT,
    agent_name TEXT,
    source_dc TEXT,
    mini_dc TEXT,
    last_active_date TEXT,
    prev_active_date TEXT,
    active_dates_csv TEXT
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
    WITH latest_dates AS (
        SELECT DISTINCT report_date
        FROM d1_agent_view
        ORDER BY report_date DESC
        LIMIT GREATEST(COALESCE(p_days, 15), 1)
    ),
    filtered AS (
        SELECT
            a.report_date,
            REGEXP_REPLACE(UPPER(TRIM(a.casper_fhr_id)), '^(\d+)\.0+$', '\1') AS casper_id,
            COALESCE(NULLIF(TRIM(a.agent_name), ''), '') AS agent_name,
            UPPER(COALESCE(NULLIF(TRIM(a.source_dc), ''), '')) AS source_dc,
            UPPER(COALESCE(NULLIF(TRIM(a.dc), ''), '')) AS mini_dc
        FROM d1_agent_view a
        INNER JOIN latest_dates ld ON ld.report_date = a.report_date
        WHERE a.casper_fhr_id IS NOT NULL
          AND UPPER(TRIM(a.casper_fhr_id)) NOT IN ('', 'NONE', 'NAN', 'NAT', 'NULL', 'N/A', '0')
    ),
    per_agent_dates AS (
        SELECT
            f.casper_id,
            ARRAY_AGG(DISTINCT f.report_date ORDER BY f.report_date DESC) AS active_dates
        FROM filtered f
        GROUP BY f.casper_id
    ),
    latest_meta AS (
        SELECT DISTINCT ON (f.casper_id)
            f.casper_id,
            f.agent_name,
            f.source_dc,
            CASE WHEN f.mini_dc <> '' THEN f.mini_dc ELSE f.source_dc END AS mini_dc
        FROM filtered f
        ORDER BY
            f.casper_id,
            f.report_date DESC,
            (f.agent_name <> '') DESC,
            (f.source_dc <> '') DESC,
            (f.mini_dc <> '') DESC
    )
    SELECT
        pad.casper_id::TEXT,
        lm.agent_name::TEXT,
        lm.source_dc::TEXT,
        lm.mini_dc::TEXT,
        TO_CHAR(pad.active_dates[1], 'YYYY-MM-DD')::TEXT AS last_active_date,
        COALESCE(TO_CHAR(pad.active_dates[2], 'YYYY-MM-DD'), '')::TEXT AS prev_active_date,
        (
            SELECT STRING_AGG(TO_CHAR(d, 'YYYY-MM-DD'), ',' ORDER BY d DESC)
            FROM UNNEST(pad.active_dates) AS d
        )::TEXT AS active_dates_csv
    FROM per_agent_dates pad
    INNER JOIN latest_meta lm ON lm.casper_id = pad.casper_id
    ORDER BY pad.active_dates[1] DESC, pad.casper_id ASC;
$$;
