#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

/* Sample the private RF1 process only. Record times, lengths and descriptor
   numbers. No request or response payloads enter the fixed-size mapping. */
enum { CAPACITY = 16384, RECEIVE = 1, WRITE = 2 };
struct sample {
    uint64_t begin, end;
    int64_t bytes;
    int32_t fd, kind;
};
struct samples {
    uint64_t magic;
    _Atomic uint64_t used;
    struct sample item[CAPACITY];
};
_Static_assert(sizeof(struct sample) == 32, "trace reader expects 32-byte entries");
static struct samples *data;
static ssize_t (*real_recv)(int, void *, size_t, int);
static ssize_t (*real_writev)(int, const struct iovec *, int);

static void initialize(void) __attribute__((constructor));
static void initialize(void) {
    real_recv = dlsym(RTLD_NEXT, "recv");
    real_writev = dlsym(RTLD_NEXT, "writev");
    const char *path = getenv("PL_FETCH_SAMPLE_FILE");
    if (!real_recv || !real_writev || !path) {
        _exit(73);
    }
    int fd = open(path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0 || ftruncate(fd, sizeof(*data)) < 0) {
        _exit(74);
    }
    data = mmap(NULL, sizeof(*data), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (data == MAP_FAILED) {
        _exit(75);
    }
    data->magic = UINT64_C(0x504c534f434b3031);
}

static uint64_t stamp(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t) != 0) {
        _exit(76);
    }
    return (uint64_t)t.tv_sec * UINT64_C(1000000000) + (uint64_t)t.tv_nsec;
}

static void record(uint64_t begin, uint64_t end, ssize_t bytes, int fd, int kind) {
    if (bytes <= 0) {
        return;
    }
    uint64_t i = atomic_fetch_add_explicit(&data->used, 1, memory_order_relaxed);
    if (i < CAPACITY) {
        data->item[i] = (struct sample){begin, end, bytes, fd, kind};
    }
}

ssize_t recv(int fd, void *buf, size_t size, int flags) {
    uint64_t begin = stamp();
    ssize_t bytes = real_recv(fd, buf, size, flags);
    int saved = errno;
    record(begin, stamp(), bytes, fd, RECEIVE);
    errno = saved;
    return bytes;
}

ssize_t writev(int fd, const struct iovec *vec, int count) {
    uint64_t begin = stamp();
    ssize_t bytes = real_writev(fd, vec, count);
    int saved = errno;
    record(begin, stamp(), bytes, fd, WRITE);
    errno = saved;
    return bytes;
}
