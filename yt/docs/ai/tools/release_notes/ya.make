PY3_LIBRARY()

PY_SRCS(
    release_notes_policy.py
    release_notes_repair.py
    release_notes_translation.py
    release_notes_watch.py
)

END()

RECURSE_FOR_TESTS(tests)
