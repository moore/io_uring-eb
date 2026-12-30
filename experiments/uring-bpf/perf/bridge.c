/* SPDX-License-Identifier: GPL-2.0-only */
/* One server process per measurement. Only the query thread issues I/O.
 * The optional native build prepares the ring before starting workers. */
#define _GNU_SOURCE
#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>

static _Noreturn void finish(int ok)
{
    exit(ok ? 0 : 1);
}

#define CHECK(x) do { if (!(x)) { \
    fprintf(stderr, "ring %s:%d %s (%s)\n", __FILE__, __LINE__, #x, strerror(errno)); \
    finish(0); \
} } while (0)
#include "../ring.h"

#ifdef UKV_GROUP
#define preload group_preload
#define open_loop group_open
#define run_loop group_run
#define OBJECT "/group.bpf.o"
#elif defined(UKV_BENCH)
#define preload wide_preload
#define open_loop wide_open
#define run_loop wide_run
#define OBJECT "/wide.bpf.o"
#else
#define preload fixture_preload
#define open_loop fixture_open
#define run_loop fixture_run
#define OBJECT "/lookup.bpf.o"
#endif

#ifdef UKV_NATIVE
/* Compile each fixed program into the binary. The process never opens a
 * caller-specified program file with elevated capabilities. */
#include "embedded.h"
static unsigned jit_bytes;

void preload(void)
{
    struct bpf_prog_info info = setup_ring(NULL, program, sizeof(program),
                                           IORING_SETUP_R_DISABLED);
    jit_bytes = info.jited_prog_len;
}
#endif

/* The returned JIT size serves as evidence that a real program was attached. */
unsigned open_loop(int fd, uint64_t size, unsigned tables, unsigned max_value)
{
#ifdef UKV_NATIVE
    CHECK(jit_bytes && getuid() != 0);
    /* The thread enabling a disabled SINGLE_ISSUER ring becomes its issuer. */
    CHECK(syscall(SYS_io_uring_register, ring, IORING_REGISTER_ENABLE_RINGS, NULL, 0) == 0);
#else
    CHECK(getppid() == 1 && access("/ukv-plan.json", R_OK) == 0);
    const char *path = OBJECT;
#ifdef UKV_GROUP
    /* Guest-only control. The two objects have the same ring and slot ABI. */
    const char *mode = getenv("UKV_LOOKUP");
    if (mode && !strcmp(mode, "checkpoint"))
        path = "/checkpoint.bpf.o";
#endif
    unsigned jit_bytes = setup(path).jited_prog_len;
#endif
    for (unsigned i = 0; i < LANES; ++i) {
        struct slot *s = &r->slots[i];
        s->page_addr = (uintptr_t)s->page;
        s->probe_addr = (uintptr_t)s->probe;
        s->fd = fd;
        s->gate_fd = -1;
        s->req.size = size;
        s->req.tables = tables;
        s->req.max_value = max_value;
    }
    return jit_bytes;
}

struct item {
    const unsigned char *key;
    uint64_t offset;
    uint32_t key_len, op, len, pages, keys, tables;
};
_Static_assert(sizeof(struct item) == 40, "Rust item size");

unsigned run_loop(struct item *items, unsigned n)
{
    CHECK(n && n <= LANES);
    r->count = n;
    r->started = r->done = r->steps = r->idle = 0;
    r->error = 0;
    unsigned total = 0;
#ifdef UKV_GROUP
    r->staged = r->submits = 0;
#endif
    for (unsigned i = 0; i < n; ++i) {
        struct slot *s = &r->slots[i];
        struct item *item = &items[i];
        CHECK(item->key_len && item->key_len <= KEY_BYTES);
        s->req.key_len = item->key_len;
        memcpy(s->req.key, item->key, item->key_len);
        s->req.op = BEGIN;
        s->reads = s->completed = 0;
#ifdef UKV_BENCH
        s->pages = s->tables = 0;
#endif
    }
    /* Never retry the whole group or fall back to the baseline on an error. */
    int ret = syscall(SYS_io_uring_enter, ring, 0, 0, 0, NULL, 0);
    if (ret || r->error || r->done != ((1u << n) - 1)) {
        fprintf(stderr, "enter=%d errno=%d error=%d steps=%u started=%u done=%u\n",
                ret, errno, r->error, r->steps, r->started, r->done);
        finish(0);
    }
    for (unsigned i = 0; i < n; ++i) {
        struct slot *s = &r->slots[i];
        struct item *item = &items[i];
        CHECK(s->completed && s->completed == s->reads && s->reads <= MAX_READS);
        CHECK(s->req.op >= HIT && s->req.op <= DELETED);
        item->op = s->req.op;
        item->offset = s->req.offset;
        item->len = s->req.len;
#ifdef UKV_BENCH
        item->pages = s->pages;
        item->tables = s->tables;
#else
        /* Only the wider object records the first-page bit. */
        item->pages = item->tables = 0;
        for (unsigned j = 0; j < s->reads; ++j)
            item->pages += s->trace[j].op == PAGE;
#endif
        item->keys = s->reads - item->pages;
        total += s->reads;
    }
#ifdef UKV_GROUP
    CHECK(!r->staged && r->submits && r->submits <= total);
    return r->submits;
#else
    return total;
#endif
}
