-- Schéma principal pour le stockage des agrégats Spark Structured Streaming
CREATE TABLE IF NOT EXISTS public.trends (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    source       TEXT        NOT NULL,
    word         TEXT        NOT NULL,
    count        BIGINT      NOT NULL
);

-- Index existants et complémentaire pour accélérer les requêtes par fenêtre / source
CREATE INDEX IF NOT EXISTS idx_trends_source_window
    ON public.trends (source, window_start DESC);

CREATE INDEX IF NOT EXISTS idx_trends_window_start
    ON public.trends (window_start DESC);

CREATE INDEX IF NOT EXISTS idx_trends_window_end_source_count
    ON public.trends (window_end DESC, source, count DESC);

-- Vue sur la dernière fenêtre fermée (pratique pour tests, exports et pont Kibana)
CREATE OR REPLACE VIEW public.v_top_trends_latest AS
WITH last_win AS (
    SELECT MAX(window_end) AS w_end FROM public.trends
)
SELECT
    t.window_start,
    t.window_end,
    t.source,
    t.word,
    SUM(t.count) AS total
FROM public.trends t
CROSS JOIN last_win
WHERE t.window_end = last_win.w_end
GROUP BY t.window_start, t.window_end, t.source, t.word;
