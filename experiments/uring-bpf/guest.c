/* SPDX-License-Identifier: GPL-2.0-only */
/* Static initramfs test process. This program runs only as the guest's init. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/mount.h>
#include <sys/utsname.h>
#include <sys/uio.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <linux/io_uring.h>
#include <bpf/libbpf.h>
#include <bpf/bpf.h>

#include "shared.h"

static void finish(int ok)
{
    puts(ok ? "UKV_FIXTURE PASS" : "UKV_FIXTURE FAIL");
    fflush(stdout);
    /* The harness terminates only its own QEMU process on the serial marker. */
    for (;;)
        pause();
}

#define CHECK(expr) do {                                                    \
    if (!(expr)) {                                                          \
        printf("FAIL at guest.c:%d: %s (%s)\n", __LINE__, #expr,             \
               strerror(errno));                                            \
        finish(0);                                                          \
    }                                                                       \
} while (0)

#include "ring.h"

static void clear_slot(unsigned id)
{
    struct slot *s = &r->slots[id];
    memset(s, 0, sizeof(*s));
    s->page_addr = (uintptr_t)s->page;
    s->probe_addr = (uintptr_t)s->probe;
    s->gate_fd = -1;
    s->fd = -1;
}

static void prepare(unsigned int count)
{
    CHECK(count && count <= LANES);
    r->count = count;
    r->return_one = 0;
    r->started = r->done = r->steps = r->idle = 0;
    r->error = 0;
#ifdef UKV_GROUP
    r->staged = r->submits = 0;
#endif
    for (unsigned int i = 0; i < count; ++i)
        clear_slot(i);
}

static void enter_until(unsigned expected)
{
#ifdef UKV_FIXED_BUFFERS
    static int registered;
    if (!registered) {
        struct iovec iov[LANES * 2];
        for (unsigned i = 0; i < LANES; i++) {
            iov[2*i] = (struct iovec){ r->slots[i].page, PAGE_BYTES };
            iov[2*i+1] = (struct iovec){ r->slots[i].probe, PROBE_BYTES };
        }
        CHECK(!syscall(SYS_io_uring_register, ring, IORING_REGISTER_BUFFERS, iov, LANES * 2));
        registered = 1;
    }
#endif
#ifdef UKV_FIXED_FILE
    /* The correctness corpus can select a different file per lane. */
    int fds[LANES];
    for (unsigned i = 0; i < r->count; i++) {
        fds[i] = r->slots[i].fd;
        r->slots[i].fd = i;
    }
    CHECK(!syscall(SYS_io_uring_register, ring, IORING_REGISTER_FILES, fds, r->count));
#endif
    int ret = syscall(SYS_io_uring_enter, ring, 0, 0, 0, NULL, 0);
#ifdef UKV_FIXED_FILE
    CHECK(!syscall(SYS_io_uring_register, ring, IORING_UNREGISTER_FILES, NULL, 0));
    for (unsigned i = 0; i < r->count; i++)
        r->slots[i].fd = fds[i];
#endif
    if (ret || r->error || r->done != expected) {
        printf("loop ret=%d errno=%d err=%d steps=%u idle=%u started=%u done=%u\n",
               ret, errno, r->error, r->steps, r->idle, r->started, r->done);
        finish(0);
    }
}

static void enter(void)
{
    enter_until((1u << r->count) - 1);
}

static void test_cases(void);

int main(void)
{
    if (getpid() != 1) {
        fputs("Run this test inside the fixture guest.\n", stderr);
        return 2;
    }
    setbuf(stdout, NULL);
    setbuf(stderr, NULL);
    struct utsname os;
    CHECK(uname(&os) == 0);
    printf("UKV_FIXTURE boot linux=%s arch=%s\n", os.release, os.machine);
    CHECK(mount("proc", "/proc", "proc", 0, NULL) == 0);
    CHECK(mount("sysfs", "/sys", "sysfs", 0, NULL) == 0);
    CHECK(access("/sys/kernel/btf/vmlinux", R_OK) == 0);
    struct bpf_prog_info info = setup("/lookup.bpf.o");
    printf("UKV_BPF type=struct_ops xlated_bytes=%u jited_bytes=%u verified_insns=%u\n",
           info.xlated_prog_len, info.jited_prog_len, info.verified_insns);
#ifdef UKV_BENCH
    puts(verifier_log);
#endif
    test_cases();
    bpf_link__destroy(attached);
    bpf_object__close(obj);
    close(ring);
    finish(1);
}

/* The oracle is read only by the test driver. No expected I/O or result is
 * present in the region passed to the BPF program. */
struct example {
    char name[32];
    struct request input;
    __u64 offset;
    __u32 op, len, reads;
    unsigned char value[PAGE_BYTES];
    struct event trace[MAX_READS];
};

static unsigned nibble(char c)
{
    if (c >= '0' && c <= '9')
        return c - '0';
    CHECK(c >= 'a' && c <= 'f');
    return c - 'a' + 10;
}

static unsigned decode(const char *src, unsigned char *dst, size_t capacity)
{
    size_t n = strlen(src);
    CHECK(n % 2 == 0 && n / 2 <= capacity);
    for (size_t i = 0; i < n; i += 2)
        dst[i / 2] = nibble(src[i]) * 16 + nibble(src[i+1]);
    return n / 2;
}

static void read_case(FILE *file, struct example *ex)
{
    char key[513], value[8194];
    struct request *q = &ex->input;
    memset(ex, 0, sizeof(*ex));
    CHECK(fscanf(file, "%31s %512s %llu %u %u %u %llu %u %u %8193s",
          ex->name, key, &q->size, &q->tables, &q->max_value,
          &ex->op, &ex->offset, &ex->len, &ex->reads, value) == 10);
    q->key_len = decode(key, q->key, sizeof(q->key));
    CHECK(q->key_len > 0 && ex->op >= HIT && ex->op <= CORRUPT && ex->reads <= MAX_READS);
    if (ex->op == HIT) {
        CHECK(value[0] == '+');
        CHECK(decode(value + 1, ex->value, sizeof(ex->value)) == ex->len);
    }
    for (unsigned i = 0; i < ex->reads; ++i) {
        struct event *ev = &ex->trace[i];
        CHECK(fscanf(file, "%llu %u %u", &ev->offset, &ev->len, &ev->op) == 3);
    }
}

static void start(unsigned id, const struct example *ex)
{
    struct slot *s = &r->slots[id];
    char path[48];
    CHECK(strchr(ex->name, '/') == NULL);
    snprintf(path, sizeof(path), "/data/%s", ex->name);
    s->fd = open(path, O_RDONLY);
    struct stat st;
    CHECK(s->fd >= 0 && fstat(s->fd, &st) == 0 && (__u64)st.st_size == ex->input.size);
    s->req = ex->input;
}

static void verify(unsigned id, const struct example *ex)
{
    struct slot *s = &r->slots[id];
    struct request *q = &s->req;
    if (q->op != ex->op || q->offset != ex->offset || q->len != ex->len ||
        s->reads != ex->reads || s->completed != s->reads) {
        printf("result %s op=%u/%u offset=%llu/%llu len=%u/%u reads=%u/%u done=%u res=%d\n",
               ex->name, q->op, ex->op, q->offset, ex->offset, q->len, ex->len,
               s->reads, ex->reads, s->completed, s->last_res);
        finish(0);
    }
#ifdef UKV_BENCH
    /* The benchmark object exposes counts in place of the individual trace. */
    unsigned expected_pages = 0;
    for (unsigned i = 0; i < ex->reads; ++i)
        expected_pages += ex->trace[i].op == PAGE;
    CHECK(s->pages == expected_pages);
#else
    for (unsigned i = 0; i < ex->reads; ++i) {
        const struct event *want = &ex->trace[i], *got = &s->trace[i];
        if (got->offset != want->offset || got->op != want->op || got->len != want->len) {
            printf("trace %s[%u] op=%u/%u offset=%llu/%llu len=%u/%u\n",
                   ex->name, i, got->op, want->op, got->offset, want->offset, got->len, want->len);
            finish(0);
        }
    }
#endif
    if (ex->op == HIT) {
        /* Payload validation happens after the lookup has returned. */
        unsigned char bytes[PAGE_BYTES];
        CHECK(pread(s->fd, bytes, q->len, q->offset) == q->len);
        CHECK(memcmp(bytes, ex->value, q->len) == 0);
    }
    CHECK(close(s->fd) == 0);
}

#ifndef UKV_BENCH
struct gate {
    int fd;
    unsigned observed;
    unsigned char page[PAGE_BYTES];
};

static void *release_page(void *opaque)
{
    struct gate *gate = opaque;
    /* Never touch either slot while BPF owns it. Observe the completion bit,
     * then release a single withheld page. Always unblock the guest on timeout. */
    for (unsigned i = 0; i < 3000; i++) {
        gate->observed = __atomic_load_n(&r->done, __ATOMIC_ACQUIRE);
        if (gate->observed & 2)
            break;
        usleep(1000);
    }
    CHECK(write(gate->fd, gate->page, sizeof(gate->page)) == PAGE_BYTES);
    CHECK(close(gate->fd) == 0);
    return NULL;
}

static void overlap(const struct example *pair)
{
    int fds[2];
    pthread_t thread;
    prepare(2);
    start(0, &pair[0]);
    start(1, &pair[1]);
    CHECK(pipe(fds) == 0);
    struct gate gate = { .fd = fds[1] };
    CHECK(pair[0].trace[0].op == PAGE);
    CHECK(pread(r->slots[0].fd, gate.page, PAGE_BYTES, pair[0].trace[0].offset) == PAGE_BYTES);
    r->slots[0].gate_fd = fds[0];
    CHECK(pthread_create(&thread, NULL, release_page, &gate) == 0);
    enter();
    CHECK(pthread_join(thread, NULL) == 0);
    CHECK(close(fds[0]) == 0);
    CHECK(gate.observed == 2);
    CHECK(r->slots[1].finish_step < r->slots[0].finish_step);
    verify(0, &pair[0]);
    verify(1, &pair[1]);
    printf("UKV_OVERLAP enters=1 ready_step=%u held_step=%u done_before_release=%u\n",
           r->slots[1].finish_step, r->slots[0].finish_step, gate.observed);
}

static void return_ready(const struct example *pair)
{
    /* Only this thread can open the gate. If the kernel waits for both
     * results, the host watchdog will time out instead of granting a pass. */
    int fds[2];
    prepare(2);
    r->return_one = 1;
    start(0, &pair[0]);
    CHECK(pipe(fds) == 0);
    struct slot *held = &r->slots[0];
    held->gate_fd = fds[0];
    unsigned char page[PAGE_BYTES];
    CHECK(pread(held->fd, page, sizeof(page), pair[0].trace[0].offset) == PAGE_BYTES);
    for (unsigned i = 0; i < 32; ++i) {
        if (i) {
            /* Lane 1 has retired fully, including its last CQE. Refill it
             * while leaving the outstanding SQE and lane 0 untouched. */
            clear_slot(1);
            r->done = 0;
            r->started = 1;
        }
        const struct example *ready = &pair[i % 2 ? 0 : 1];
        start(1, ready);
        enter_until(2);
        CHECK(held->reads == 1 && !held->completed && !held->finish_step);
        verify(1, ready);
    }
    CHECK(write(fds[1], page, sizeof(page)) == PAGE_BYTES);
    CHECK(close(fds[1]) == 0);
    enter();
    verify(0, &pair[0]);
    CHECK(close(fds[0]) == 0);
    puts("UKV_YIELD returned_before_release=32 held_reads_before_release=1 resumed=ok");
}

static void failed_reads(const struct example *ex)
{
    /* Invalid descriptor, EOF and a short first page must never be a miss. */
    int results[] = { -EBADF, 0, 11 };
    for (unsigned i = 0; i < sizeof(results) / sizeof(results[0]); ++i) {
        prepare(1);
        struct slot *s = &r->slots[0];
        s->req = ex->input;
        if (results[i] >= 0) {
            int fds[2];
            CHECK(pipe(fds) == 0);
            s->gate_fd = fds[0];
            CHECK(write(fds[1], "short input", results[i]) == results[i]);
            CHECK(close(fds[1]) == 0);
        }
        enter();
        CHECK(s->req.op == IO_ERROR && s->last_res == results[i]);
        CHECK(s->reads == 1 && s->completed == 1);
        if (s->gate_fd >= 0)
            CHECK(close(s->gate_fd) == 0);
    }
    prepare(1);
    struct slot *s = &r->slots[0];
    s->req = ex->input;
    s->fd = open("/data/truncated", O_RDONLY);
    CHECK(s->fd >= 0);
    enter();
    CHECK(s->reads == 2 && s->completed == 2 && s->trace[1].op == CANDIDATE);
    CHECK(s->req.op == IO_ERROR && s->last_res == 11);
    CHECK(close(s->fd) == 0);

    for (unsigned len = 0; len <= KEY_BYTES + 1; len += KEY_BYTES + 1) {
        prepare(1);
        s->req = ex->input;
        s->req.key_len = len;
        enter();
        CHECK(s->req.op == CORRUPT && !s->reads);
    }
    prepare(1);
    start(0, ex);
    enter();
    verify(0, ex);
    puts("UKV_ERRORS bad_fd=ok eof=ok short_page=ok short_key=ok key_bounds=ok recovery=ok");
}

#endif

static void test_cases(void)
{
    FILE *file = fopen("/data/cases", "r");
    unsigned n, types[CORRUPT + 1] = {}, pages = 0, probes = 0, longest = 0;
    CHECK(file != NULL && fscanf(file, "%u", &n) == 1 && n >= 2);
    struct example ex, pair[2];
    for (unsigned i = 0; i < n; ++i) {
        read_case(file, &ex);
        if (i < 2)
            pair[i] = ex;
        prepare(1);
        start(0, &ex);
        enter();
        verify(0, &ex);
        types[ex.op]++;
        if (ex.reads > longest)
            longest = ex.reads;
        for (unsigned j = 0; j < ex.reads; ++j) {
            if (ex.trace[j].op == PAGE)
                pages++;
            else
                probes++;
        }
    }
    char trailing;
    CHECK(fscanf(file, " %c", &trailing) == EOF && feof(file));
    CHECK(fclose(file) == 0);
    CHECK(types[HIT] && types[MISS] && types[DELETED] && types[CORRUPT]);
    CHECK(longest > CQ_COUNT && pair[0].op == HIT && pair[1].op == HIT);
    printf("UKV_SEARCH cases=%u enters=%u hits=%u misses=%u tombstones=%u corrupt=%u\n",
           n, n, types[HIT], types[MISS], types[DELETED], types[CORRUPT]);
#ifdef UKV_BENCH
    printf("UKV_READS pages=%u probes=%u reads=%u longest=%u\n",
           pages, probes, pages + probes, longest);
    prepare(LANES);
    for (unsigned i = 0; i < LANES; ++i)
        start(i, &pair[i & 1]);
    enter();
    for (unsigned i = 0; i < LANES; ++i)
        verify(i, &pair[i & 1]);
    printf("UKV_GROUP %u passed\n", LANES);
#ifdef UKV_SEARCH
    /* Replay every case alongside unrelated lookups of different depths.
     * Rotate the group size so lanes finish at different callbacks. */
    file = fopen("/data/cases", "r");
    unsigned left;
    CHECK(file != NULL && fscanf(file, "%u", &left) == 1 && left == n);
    struct example batch[LANES];
    unsigned groups = 0;
    while (left) {
        unsigned width = groups++ % LANES + 1;
        if (width > left)
            width = left;
        prepare(width);
        for (unsigned i = 0; i < width; ++i) {
            read_case(file, &batch[i]);
            start(i, &batch[i]);
        }
        enter();
        CHECK(!r->staged && r->submits);
        for (unsigned i = 0; i < width; ++i)
            verify(i, &batch[i]);
        left -= width;
    }
    CHECK(fclose(file) == 0);
    printf("UKV_MIXED %u cases in %u groups passed\n", n, groups);
#endif
#else
    printf("UKV_TRACE pages=%u probes=%u reads=%u longest=%u\n",
           pages, probes, pages + probes, longest);
    failed_reads(&pair[0]);
    overlap(pair);
    return_ready(pair);
#endif
}
