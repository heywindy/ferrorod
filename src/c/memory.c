/* What this process holds, and what the machine has. No library of Blood says either. */
#define _GNU_SOURCE
#include <stdint.h>
#include <dirent.h>
#include <signal.h>
#ifdef __linux__
#include <ucontext.h>
#endif
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach.h>
#include <malloc/malloc.h>
#include <sys/sysctl.h>
#else
#include <malloc.h>
#endif

/* What malloc has given out. It also counts room that was asked for and not yet written. 0 where nobody says. */
uint64_t ferrorod_in_use(void) {
#ifdef __APPLE__
    malloc_statistics_t s;
    malloc_zone_statistics(NULL, &s);
    return s.size_in_use;
#elif defined(__GLIBC__) && (__GLIBC__ > 2 || __GLIBC_MINOR__ >= 33)
    struct mallinfo2 s = mallinfo2();
    return (uint64_t)s.uordblks + (uint64_t)s.hblkhd;
#else
    return 0;
#endif
}

/* What the system counts for this process. Pages of files do not count: it takes them back by itself.
   Pages that were freed can still be in here, and on a Mac those that were marked as reusable and used again are missing. So this says what the
   machine sees, and not what is alive. */
uint64_t ferrorod_footprint(void) {
#ifdef __APPLE__
    task_vm_info_data_t v;
    mach_msg_type_number_t n = TASK_VM_INFO_COUNT;
    return task_info(mach_task_self(), TASK_VM_INFO, (task_info_t)&v, &n) == KERN_SUCCESS ? v.phys_footprint : 0;
#else
    unsigned long all = 0, resident = 0, shared = 0;
    FILE *f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    int n = fscanf(f, "%lu %lu %lu", &all, &resident, &shared);
    fclose(f);
    return n == 3 && resident > shared ? (uint64_t)(resident - shared) * (uint64_t)sysconf(_SC_PAGESIZE) : 0;
#endif
}

/* Gives back what was freed. */
void ferrorod_trim(void) {
#ifdef __APPLE__
    malloc_zone_pressure_relief(NULL, 0);
#elif defined(__GLIBC__)
    malloc_trim(0);
#endif
}

/* The bytes of memory of this machine, or of the container around this process. */
uint64_t ferrorod_machine(void) {
#ifdef __APPLE__
    uint64_t n = 0;
    size_t size = sizeof n;
    return sysctlbyname("hw.memsize", &n, &size, NULL, 0) == 0 ? n : 0;
#else
    uint64_t all = (uint64_t)sysconf(_SC_PHYS_PAGES) * (uint64_t)sysconf(_SC_PAGESIZE);
    const char *files[] = {"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"};
    for (int i = 0; i < 2; i++) {
        unsigned long long own;
        FILE *f = fopen(files[i], "r");
        if (!f) continue;
        if (fscanf(f, "%llu", &own) == 1 && own < all) all = own;
        fclose(f);
    }
    return all;
#endif
}

/* How many names a folder has. 0 where there is none. */
static uint64_t entries(const char *folder) {
    DIR *d = opendir(folder);
    if (!d) return 0;
    uint64_t n = 0;
    for (struct dirent *e; (e = readdir(d));) n += e->d_name[0] != '.';
    closedir(d);
    return n;
}

/* The threads of this process, and the files and connections that it has open. */
uint64_t ferrorod_threads(void) {
#ifdef __APPLE__
    struct proc_taskinfo t;
    return proc_pidinfo(getpid(), PROC_PIDTASKINFO, 0, &t, sizeof t) == sizeof t ? (uint64_t)t.pti_threadnum : 0;
#else
    return entries("/proc/self/task");
#endif
}

/* The queues by which threads wait for the network. Each thread that waits has one of its own, from the first time on. */
uint64_t ferrorod_queues(void) {
    uint64_t n = 0;
#ifdef __APPLE__
    struct proc_fdinfo all[4096];
    int size = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, all, sizeof all);
    for (int i = 0; i < size / (int)sizeof all[0]; i++) n += all[i].proc_fdtype == PROX_FDTYPE_KQUEUE;
#else
    DIR *d = opendir("/proc/self/fd");
    if (!d) return 0;
    for (struct dirent *e; (e = readdir(d));) {
        char to[64];
        ssize_t k = readlinkat(dirfd(d), e->d_name, to, sizeof to - 1);
        if (k <= 0) continue;
        to[k] = 0;
        n += strstr(to, "[eventpoll]") != NULL;
    }
    closedir(d);
#endif
    return n;
}

/* All but the queues. */
uint64_t ferrorod_files(void) {
    uint64_t n = entries("/dev/fd"), queues = ferrorod_queues();
    /* The folder itself was open. */
    return n > queues ? n - 1 - queues : 0;
}

uint64_t ferrorod_cores(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    return n > 0 ? (uint64_t)n : 1;
}

/* Linux hands a signal for the process to any thread that does not hold it back, and the library that watches signals holds them back only in the
   thread that asks. The threads that were there before would let the process end. So the first signal that comes to such a thread makes it hold them
   back too, and is sent again: it passes each thread once at most and then waits for who watches. A program that is started later has none of this,
   as handlers do not go over to it. */
#ifdef __linux__
static void hand_on(int which, siginfo_t *info, void *context) {
    (void)info;
    sigset_t *held = &((ucontext_t *)context)->uc_sigmask;
    sigaddset(held, SIGINT);
    sigaddset(held, SIGTERM);
    sigaddset(held, SIGHUP);
    kill(getpid(), which);
}
#endif

void ferrorod_watched(void) {
#ifdef __linux__
    struct sigaction a;
    memset(&a, 0, sizeof a);
    a.sa_sigaction = hand_on;
    a.sa_flags = SA_SIGINFO | SA_RESTART;
    sigfillset(&a.sa_mask);
    sigaction(SIGINT, &a, NULL);
    sigaction(SIGTERM, &a, NULL);
    sigaction(SIGHUP, &a, NULL);
#endif
}
