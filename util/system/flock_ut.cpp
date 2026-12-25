#include "flock.h"
#include "file_lock.h"
#include "guard.h"
#include "tempfile.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

#if defined(_unix_)
    #include <poll.h>
    #include <signal.h>
    #include <sys/time.h>
    #include <sys/wait.h>
    #include <unistd.h>

namespace {
    volatile sig_atomic_t SignalPipe = -1;
    volatile sig_atomic_t SignalCount = 0;

    void NotifySignal(int) {
        const int savedErrno = errno;
        if (SignalCount < 3) {
            ++SignalCount;
            const char notification = 's';
            if (write(SignalPipe, &notification, 1) != 1) {
                _exit(2);
            }
        }
        errno = savedErrno;
    }
}
#endif

Y_UNIT_TEST_SUITE(TFileLockTest) {
    Y_UNIT_TEST(TestFlock) {
        TTempFileHandle tmp("./file");

        UNIT_ASSERT_EQUAL(Flock(tmp.GetHandle(), LOCK_EX), 0);
        UNIT_ASSERT_EQUAL(Flock(tmp.GetHandle(), LOCK_UN), 0);
    }

#if defined(_unix_)
    Y_UNIT_TEST(TestFileFlockInterrupted) {
        TTempFileHandle holder("./file.interrupted");
        holder.Flock(LOCK_EX);

        int pipeFds[2];
        UNIT_ASSERT_VALUES_EQUAL(pipe(pipeFds), 0);
        TFileHandle reader(pipeFds[0]);
        TFileHandle writer(pipeFds[1]);
        pid_t child = fork();
        UNIT_ASSERT_C(child >= 0, "fork failed");
        if (child == 0) {
            // The handler, signal mask and timer exist only in this child.
            // Closing the inherited descriptor preserves the parent's lock.
            holder.Close();
            reader.Close();
            SignalPipe = writer;
            SignalCount = 0;
            struct sigaction action = {};
            action.sa_handler = NotifySignal;
            sigemptyset(&action.sa_mask);
            sigset_t signals;
            sigemptyset(&signals);
            sigaddset(&signals, SIGALRM);
            if (sigaction(SIGALRM, &action, nullptr) != 0 ||
                sigprocmask(SIG_UNBLOCK, &signals, nullptr) != 0) {
                _exit(2);
            }
            try {
                TFile waiter(holder.Name(), OpenExisting | RdWr);
                // Repeated signals exercise retries while the parent holds
                // the lock. Delays alone never trigger the parent's unlock.
                struct itimerval timer = {};
                timer.it_value.tv_usec = 10000;
                timer.it_interval = timer.it_value;
                if (setitimer(ITIMER_REAL, &timer, nullptr) != 0) {
                    _exit(2);
                }
                waiter.Flock(LOCK_EX);
                waiter.Flock(LOCK_UN);
                _exit(0);
            } catch (...) {
                _exit(1);
            }
        }
        Y_DEFER {
            if (child > 0) {
                kill(child, SIGKILL);
                while (waitpid(child, nullptr, 0) < 0 && errno == EINTR) {
                }
            }
        };
        writer.Close();
        for (int i = 0; i < 3; ++i) {
            struct pollfd notification = {reader, POLLIN, 0};
            UNIT_ASSERT_C(poll(&notification, 1, 5000) > 0, "signal notification timed out");
            char value;
            UNIT_ASSERT_C(read(reader, &value, 1) == 1,
                          "waiter exited before retrying interrupted flock");
        }
        holder.Flock(LOCK_UN);

        // Bound the completion wait as well, including broken retry loops.
        int status = 0;
        for (int i = 0; i < 500; ++i) {
            const pid_t result = waitpid(child, &status, WNOHANG);
            if (result == child) {
                child = -1;
                UNIT_ASSERT_C(WIFEXITED(status), "waiter terminated by a signal");
                UNIT_ASSERT_VALUES_EQUAL(WEXITSTATUS(status), 0);
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(result, 0);
            poll(nullptr, 0, 10);
        }
        UNIT_FAIL("waiter did not acquire the released lock");
    }

    Y_UNIT_TEST(TestFileFlockErrors) {
        TTempFileHandle holder("./file.errors");
        TFile waiter(holder.Name(), OpenExisting | RdWr);
        holder.Flock(LOCK_EX);
        try {
            waiter.Flock(LOCK_EX | LOCK_NB);
            UNIT_FAIL("nonblocking flock acquired a contended lock");
        } catch (const TFileError& error) {
            UNIT_ASSERT(error.Status() == EWOULDBLOCK || error.Status() == EAGAIN);
        }
        holder.Flock(LOCK_UN);
        waiter.Flock(LOCK_EX | LOCK_NB);
        waiter.Flock(LOCK_UN);
        waiter.Close();
        try {
            waiter.Flock(LOCK_EX);
            UNIT_FAIL("flock accepted a closed file");
        } catch (const TFileError& error) {
            UNIT_ASSERT_VALUES_EQUAL(error.Status(), EBADF);
        }
    }
#endif

    Y_UNIT_TEST(TestFileLocker) {
        TTempFileHandle tmp("./file.locker");
        TFileLock fileLockExclusive1("./file.locker");
        TFileLock fileLockExclusive2("./file.locker");
        TFileLock fileLockShared1("./file.locker", EFileLockType::Shared);
        TFileLock fileLockShared2("./file.locker", EFileLockType::Shared);
        TFileLock fileLockShared3("./file.locker", EFileLockType::Shared);
        {
            TGuard<TFileLock> guard(fileLockExclusive1);
        }
        {
            TTryGuard<TFileLock> tryGuard(fileLockExclusive1);
            UNIT_ASSERT(tryGuard.WasAcquired());
        }
        {
            TGuard<TFileLock> guard1(fileLockExclusive1);
            TTryGuard<TFileLock> guard2(fileLockExclusive2);
            UNIT_ASSERT(!guard2.WasAcquired());
        }
        {
            TGuard<TFileLock> guard1(fileLockShared1);
            TTryGuard<TFileLock> guard2(fileLockShared2);
            TTryGuard<TFileLock> guard3(fileLockShared3);
            UNIT_ASSERT(guard2.WasAcquired());
            UNIT_ASSERT(guard3.WasAcquired());
        }
        {
            TGuard<TFileLock> guard1(fileLockExclusive1);
            TTryGuard<TFileLock> guard2(fileLockShared1);
            TTryGuard<TFileLock> guard3(fileLockShared2);
            UNIT_ASSERT(!guard2.WasAcquired());
            UNIT_ASSERT(!guard3.WasAcquired());
        }
        {
            TGuard<TFileLock> guard1(fileLockShared1);
            TTryGuard<TFileLock> guard2(fileLockExclusive1);
            TTryGuard<TFileLock> guard3(fileLockShared2);
            UNIT_ASSERT(!guard2.WasAcquired());
            UNIT_ASSERT(guard3.WasAcquired());
        }
    }
} // Y_UNIT_TEST_SUITE(TFileLockTest)
