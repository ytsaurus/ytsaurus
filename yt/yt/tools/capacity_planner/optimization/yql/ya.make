PY3_LIBRARY()

PY_SRCS(
    run_collect_bundle_usage_by_period.py
)

# Запросы отдаются кубикам как ресурсы: .sql остаётся единственным местом,
# где живёт логика, и его же можно открыть в YQL UI.
RESOURCE_FILES(
    PREFIX capacity_planner/yql/
    collect_bundle_usage_by_period.sql
)

END()
