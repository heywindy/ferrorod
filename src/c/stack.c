/* The stack of every thread that Blood's runtime starts.
 *
 * A question can nest deeply: a DataFrame made with two hundred `withColumn` is a plan of two hundred levels, and
 * reading, planning and running it are recursive. The runtime asks for 8 MiB, which is enough for about fifty, and has
 * no setting for it. So its call comes here first. The memory is only reserved: a page is used when it is touched.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stddef.h>

#define ENOUGH ((size_t)512 << 20)

int pthread_attr_setstacksize(pthread_attr_t *attr, size_t size) {
    int (*real)(pthread_attr_t *, size_t) = (int (*)(pthread_attr_t *, size_t))dlsym(RTLD_NEXT, "pthread_attr_setstacksize");
    if (!real) return 0;
    /* Where so much cannot be reserved, what was asked for. */
    if (size < ENOUGH && real(attr, ENOUGH) == 0) return 0;
    return real(attr, size);
}
