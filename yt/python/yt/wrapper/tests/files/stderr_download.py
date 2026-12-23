import yt.wrapper as yt
import yt.wrapper.operation_commands as operation_commands

import faulthandler
import itertools
import signal
import sys
import threading


def main():
    signal.signal(signal.SIGINT, signal.default_int_handler)
    faulthandler.dump_traceback_later(20)
    yt.config["operation_tracker"]["stderr_download_thread_count"] = 2

    get_job_stderr = operation_commands.get_job_stderr
    downloads = itertools.count()

    def interrupt_on_first_download(*args, **kwargs):
        if next(downloads) == 0:
            assert threading.current_thread() is not threading.main_thread()
            signal.pthread_kill(threading.main_thread().ident, signal.SIGINT)
        return get_job_stderr(*args, **kwargs)

    operation_commands.get_job_stderr = interrupt_on_first_download
    try:
        operation_commands.get_jobs_with_error_or_stderr(sys.argv[1], False)
    except KeyboardInterrupt:
        return
    raise AssertionError("Expected SIGINT to interrupt stderr download")


if __name__ == "__main__":
    main()
