/*
 * TEMPORARY: minimal repro for a suspected lost wakeup in pthread_join on
 * OpenBSD 7.9 (aws/s2n-tls#6140). No s2n code involved.
 *
 * Each iteration starts two threads that do a tiny random amount of work,
 * then joins them, like s2n_examples_test does. A SIGALRM watchdog fires if a
 * join takes longer than WATCHDOG_SEC. Delivering the signal interrupts the
 * futex sleep inside pthread_join. If the join then returns at once, the
 * target thread had already exited and its wakeup was lost.
 *
 * Usage: join_repro fork|nofork <iterations>
 *   fork:   like the test, each iteration forks two children that each run
 *           the two threads; the parent waits for both.
 *   nofork: the threads run in this process.
 */
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define WATCHDOG_SEC 5
#define CHILD_KILL_SEC 20
#define EXIT_LOST_WAKEUP 42
#define STOP_AFTER 5 /* stop once this many lost wakeups or stuck children are seen */

static volatile sig_atomic_t watchdog_fired = 0;

static void on_alarm(int sig)
{
    (void) sig;
    watchdog_fired = 1;
}

static void *worker(void *arg)
{
    unsigned int seed = (unsigned int) (uintptr_t) arg;
    volatile unsigned long x = 0;
    unsigned long n = (unsigned long) (rand_r(&seed) % 200000);
    for (unsigned long i = 0; i < n; i++) {
        x += i;
    }
    return arg;
}

/* Returns 0 on success, EXIT_LOST_WAKEUP if a join needed the watchdog, 1 on error. */
static int run_threads(unsigned int seed)
{
    pthread_t a, b;
    void *ra = NULL, *rb = NULL;
    watchdog_fired = 0;
    if (pthread_create(&a, NULL, worker, (void *) (uintptr_t) (seed * 2 + 1)) != 0) {
        return 1;
    }
    if (pthread_create(&b, NULL, worker, (void *) (uintptr_t) (seed * 2 + 2)) != 0) {
        return 1;
    }
    alarm(WATCHDOG_SEC);
    if (pthread_join(a, &ra) != 0 || pthread_join(b, &rb) != 0) {
        return 1;
    }
    alarm(0);
    return watchdog_fired ? EXIT_LOST_WAKEUP : 0;
}

static void install_watchdog(void)
{
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_alarm; /* no SA_RESTART: we want the futex sleep interrupted */
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);
}

static void sleep_ms(long ms)
{
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    nanosleep(&ts, NULL);
}

int main(int argc, char **argv)
{
    if (argc != 3 || (strcmp(argv[1], "fork") != 0 && strcmp(argv[1], "nofork") != 0)) {
        fprintf(stderr, "usage: %s fork|nofork <iterations>\n", argv[0]);
        return 2;
    }
    int use_fork = strcmp(argv[1], "fork") == 0;
    long iterations = atol(argv[2]);
    long lost = 0, stuck = 0, errors = 0, joins = 0;

    install_watchdog();
    long it;
    for (it = 0; it < iterations && lost + stuck < STOP_AFTER; it++) {
        if (!use_fork) {
            int rc = run_threads((unsigned int) it);
            joins += 2;
            if (rc == EXIT_LOST_WAKEUP) {
                lost++;
                printf("LOST WAKEUP: iteration %ld (nofork), join returned only after the watchdog signal\n", it);
                fflush(stdout);
            } else if (rc != 0) {
                errors++;
            }
            continue;
        }

        pid_t pids[2];
        for (int c = 0; c < 2; c++) {
            fflush(stdout);
            pid_t pid = fork();
            if (pid == 0) {
                _exit(run_threads((unsigned int) (it * 2 + c)));
            }
            if (pid < 0) {
                perror("fork");
                return 1;
            }
            pids[c] = pid;
        }
        joins += 4;
        for (int c = 0; c < 2; c++) {
            int status = 0;
            long waited_ms = 0;
            pid_t r;
            while ((r = waitpid(pids[c], &status, WNOHANG)) == 0 && waited_ms < CHILD_KILL_SEC * 1000) {
                sleep_ms(1);
                waited_ms++;
            }
            if (r == 0) {
                stuck++;
                printf("STUCK: iteration %ld child %d (pid %d) still running after %ds even after the watchdog signal\n",
                        it, c, (int) pids[c], CHILD_KILL_SEC);
                char cmd[128];
                snprintf(cmd, sizeof(cmd), "ps -H -p %d -o pid,tid,stat,wchan", (int) pids[c]);
                fflush(stdout);
                (void) system(cmd);
                kill(pids[c], SIGKILL);
                waitpid(pids[c], &status, 0);
            } else if (WIFEXITED(status) && WEXITSTATUS(status) == EXIT_LOST_WAKEUP) {
                lost++;
                printf("LOST WAKEUP: iteration %ld child %d (pid %d), join returned only after the watchdog signal\n",
                        it, c, (int) pids[c]);
            } else if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
                errors++;
                printf("ERROR: iteration %ld child %d status 0x%x\n", it, c, status);
            }
        }
    }
    printf("== result: mode=%s iterations=%ld joins=%ld lost_wakeups=%ld stuck=%ld errors=%ld\n",
            argv[1], it, joins, lost, stuck, errors);
    return (lost || stuck || errors) ? 1 : 0;
}
