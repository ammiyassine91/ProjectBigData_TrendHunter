param(
    [int]$Limit = 50,
    [string]$OutDir = "."
)

# 1) Export CSV de la dernière fenêtre
$csvPath = Join-Path $OutDir "top_trends_latest.csv"
podman exec -i postgres-trends psql -U postgres -d trends -c "\copy (SELECT window_start, window_end, source, word, total FROM v_top_trends_latest ORDER BY total DESC LIMIT $Limit) TO STDOUT WITH CSV HEADER" | Set-Content -Encoding UTF8 $csvPath

# 2) Export JSON (NDJSON/array) léger pour aperçu / test Kibana
$jsonPath = Join-Path $OutDir "sample_trends.json"
podman exec -i postgres-trends psql -U postgres -d trends -t -A -c "SELECT json_agg(t) FROM (SELECT window_start, window_end, source, word, total FROM v_top_trends_latest ORDER BY total DESC LIMIT $Limit) t;" | Set-Content -Encoding UTF8 $jsonPath

Write-Host "Export terminé : $csvPath et $jsonPath"
