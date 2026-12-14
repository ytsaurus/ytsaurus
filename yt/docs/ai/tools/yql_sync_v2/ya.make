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
    publisher.py
    report.py
    repository.py
    summary.py
    writer.py
)

PEERDIR(contrib/python/PyYAML)

END()

RECURSE(runner)
RECURSE_FOR_TESTS(tests)
