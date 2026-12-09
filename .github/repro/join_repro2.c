/*
 * TEMPORARY: repro v2 for a suspected lost wakeup in pthread_join on OpenBSD 7.9
 * (aws/s2n-tls#6140). No s2n code. v1 (plain create/join) never hung, so v2
 * adds the conditions present in s2n_examples_test, each behind a flag.
 *
 * Every iteration forks two children connected by a non-blocking socketpair.
 * Each child starts a reader thread and a writer thread, joins the reader, then
 * the writer, then does a "shutdown handshake": it sends one byte and
 * busy-waits for the peer's byte, like the s2n shutdown loop. So while one child
 * is in pthread_join, its peer may be spinning, which is what the s2n hang
 * showed.
 *
 * Detection: each worker records when it finished. A periodic SIGALRM (every
 * WATCHDOG_SEC, blocked in the workers so it reaches the joining main thread)
 * interrupts the futex sleep in pthread_join. If a join returns more than
 * LOST_SEC after its thread had already finished, the wakeup was lost.
 *
 * Usage: join_repro2 <iterations> [--io BYTES] [--load N] [--dtor]
 *   --io BYTES  reader/writer exchange BYTES each way over the socketpair,
 *               spinning on EAGAIN (s2n_examples_test moves 1617400)
 *   --load N    keep N extra processes spinning at 100% CPU for the whole run
 *   --dtor      each worker registers a thread-specific destructor
 */
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define WATCHDOG_SEC 5
#define LOST_SEC 3.0
#define HANDSHAKE_TIMEOUT_SEC 30.0
#define CHILD_KILL_SEC 45
#define STOP_AFTER 3
#define EXIT_LOST_WAKEUP 42
#define EXIT_HANDSHAKE_TIMEOUT 43

static long g_io_bytes = 0;
static int g_dtor = 0;
static int g_fd = -1;
static pthread_key_t g_key;

struct worker {
    int is_writer;
    unsigned int seed;
    double done_at;
    long transferred;
};

static double now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double) ts.tv_sec + (double) ts.tv_nsec / 1e9;
}

static void on_alarm(int sig)
{
    (void) sig; /* only here to interrupt sleeps */
}

static void dtor(void *p)
{
    volatile unsigned long x = 0;
    for (unsigned long i = 0; i < 50000; i++) {
        x = x + i;
    }
    free(p);
}

static void *worker_fn(void *arg)
{
    struct worker *w = arg;
    if (g_dtor) {
        pthread_setspecific(g_key, malloc(64));
    }
    if (g_io_bytes > 0) {
        char buf[16384];
        long left = g_io_bytes;
        memset(buf, 'x', sizeof(buf));
        while (left > 0) {
            size_t n = left < (long) sizeof(buf) ? (size_t) left : sizeof(buf);
            ssize_t r = w->is_writer ? write(g_fd, buf, n) : read(g_fd, buf, n);
            if (r > 0) {
                left -= r;
                w->transferred += r;
            } else if (r == 0 || (errno != EAGAIN && errno != EINTR)) {
                break;
            }
        }
    } else {
        volatile unsigned long x = 0;
        unsigned long n = (unsigned long) (rand_r(&w->seed) % 200000);
        for (unsigned long i = 0; i < n; i++) {
            x = x + i;
        }
    }
    w->done_at = now();
    return NULL;
}

static void set_watchdog(int on)
{
    struct itimerval it;
    memset(&it, 0, sizeof(it));
    if (on) {
        it.it_value.tv_sec = WATCHDOG_SEC;
        it.it_interval.tv_sec = WATCHDOG_SEC;
    }
    setitimer(ITIMER_REAL, &it, NULL);
}

static int child_main(int idx, int fd, unsigned int seed)
{
    g_fd = fd;
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);

    struct worker r = { 0, seed * 2 + 1, 0, 0 }, w = { 1, seed * 2 + 2, 0, 0 };
    pthread_t rt, wt;
    sigset_t alrm;
    sigemptyset(&alrm);
    sigaddset(&alrm, SIGALRM);

    /* Workers inherit a mask that blocks SIGALRM, so it always reaches main. */
    pthread_sigmask(SIG_BLOCK, &alrm, NULL);
    if (pthread_create(&rt, NULL, worker_fn, &r) != 0 || pthread_create(&wt, NULL, worker_fn, &w) != 0) {
        return 1;
    }
    pthread_sigmask(SIG_UNBLOCK, &alrm, NULL);

    set_watchdog(1);
    double t0 = now();
    pthread_join(rt, NULL);
    double tr = now();
    pthread_join(wt, NULL);
    double tw = now();
    set_watchdog(0);

    int lost = 0;
    double late_r = tr - (r.done_at > t0 ? r.done_at : t0);
    double late_w = tw - (w.done_at > tr ? w.done_at : tr);
    if (late_r > LOST_SEC) {
        printf("LOST WAKEUP: child %d reader join returned %.1fs after the thread finished\n", idx, late_r);
        lost = 1;
    }
    if (late_w > LOST_SEC) {
        printf("LOST WAKEUP: child %d writer join returned %.1fs after the thread finished\n", idx, late_w);
        lost = 1;
    }
    if (g_io_bytes > 0 && (r.transferred != g_io_bytes || w.transferred != g_io_bytes)) {
        printf("ERROR: child %d transferred read=%ld write=%ld, expected %ld\n", idx, r.transferred, w.transferred,
                g_io_bytes);
        fflush(stdout);
        return 1;
    }
    fflush(stdout);

    /* Shutdown handshake: send one byte, busy-wait for the peer's byte. */
    char c = 'F';
    while (write(fd, &c, 1) != 1 && (errno == EAGAIN || errno == EINTR)) {
    }
    double start = now();
    for (;;) {
        ssize_t n = read(fd, &c, 1);
        if (n == 1 || n == 0 || (errno != EAGAIN && errno != EINTR)) {
            break;
        }
        if (now() - start > HANDSHAKE_TIMEOUT_SEC) {
            return EXIT_HANDSHAKE_TIMEOUT;
        }
    }
    return lost ? EXIT_LOST_WAKEUP : 0;
}

static void sleep_ms(long ms)
{
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        fprintf(stderr, "usage: %s <iterations> [--io BYTES] [--load N] [--dtor]\n", argv[0]);
        return 2;
    }
    long iterations = atol(argv[1]);
    int load = 0;
    for (int i = 2; i < argc; i++) {
        if (strcmp(argv[i], "--io") == 0 && i + 1 < argc) {
            g_io_bytes = atol(argv[++i]);
        } else if (strcmp(argv[i], "--load") == 0 && i + 1 < argc) {
            load = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--dtor") == 0) {
            g_dtor = 1;
        } else {
            fprintf(stderr, "unknown argument %s\n", argv[i]);
            return 2;
        }
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_alarm; /* no SA_RESTART: interrupt the futex sleep */
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
    if (g_dtor) {
        pthread_key_create(&g_key, dtor);
    }

    pid_t spinners[64];
    if (load > 64) {
        load = 64;
    }
    for (int i = 0; i < load; i++) {
        fflush(stdout);
        spinners[i] = fork();
        if (spinners[i] == 0) {
            volatile unsigned long x = 0;
            for (;;) {
                x = x + 1;
            }
        }
    }

    long lost = 0, stuck = 0, errors = 0, it;
    for (it = 0; it < iterations && lost + stuck < STOP_AFTER; it++) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) {
            perror("socketpair");
            return 1;
        }
        pid_t pids[2];
        for (int c = 0; c < 2; c++) {
            fflush(stdout);
            pid_t pid = fork();
            if (pid == 0) {
                close(sv[1 - c]);
                _exit(child_main(c, sv[c], (unsigned int) (it * 2 + c)));
            }
            pids[c] = pid;
        }
        close(sv[0]);
        close(sv[1]);

        for (int c = 0; c < 2; c++) {
            int status = 0;
            long waited_ms = 0;
            pid_t r;
            while ((r = waitpid(pids[c], &status, WNOHANG)) == 0 && waited_ms < CHILD_KILL_SEC * 1000L) {
                sleep_ms(1);
                waited_ms++;
            }
            if (r == 0) {
                stuck++;
                printf("STUCK: iteration %ld child %d (pid %d) still running after %ds\n",
                        it, c, (int) pids[c], CHILD_KILL_SEC);
                char cmd[128];
                snprintf(cmd, sizeof(cmd), "ps -H -p %d -o pid,tid,stat,wchan", (int) pids[c]);
                fflush(stdout);
                (void) system(cmd);
                kill(pids[c], SIGKILL);
                waitpid(pids[c], &status, 0);
            } else if (WIFEXITED(status) && WEXITSTATUS(status) == EXIT_LOST_WAKEUP) {
                lost++;
                printf("  (iteration %ld, child %d)\n", it, c);
            } else if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
                errors++;
                printf("ERROR: iteration %ld child %d status 0x%x\n", it, c, status);
            }
        }
        fflush(stdout);
    }

    for (int i = 0; i < load; i++) {
        kill(spinners[i], SIGKILL);
        waitpid(spinners[i], NULL, 0);
    }
    printf("== result: iterations=%ld io=%ld load=%d dtor=%d lost_wakeups=%ld stuck=%ld errors=%ld\n",
            it, g_io_bytes, load, g_dtor, lost, stuck, errors);
    return (lost || stuck || errors) ? 1 : 0;
}
