PY3_LIBRARY()

PY_SRCS(
    agent.py
    ci_step.py
    conflicts.py
    discover.py
    discussion.py
    doc_checks.py
    example.py
    grouping.py
    labels.py
    pipeline.py
    planning.py
    publisher.py
    queue_state.py
    report.py
    repository.py
    sandbox_state.py
    series.py
    summary.py
)

PEERDIR(contrib/python/PyYAML)

END()

RECURSE(runner)
RECURSE_FOR_TESTS(tests)
