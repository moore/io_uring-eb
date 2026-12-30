/* SPDX-License-Identifier: GPL-2.0-only */
/* One synchronous, single-issuer search ring per variant. No server bridge. */
#define _GNU_SOURCE
#include <errno.h>
#include <stdlib.h>
#include <sys/uio.h>
#include <stdio.h>
#include <unistd.h>

static _Noreturn void finish(int ok)
{
    (void)ok;
    puts("UKV_PERF FAIL search ring");
    fflush(stdout);
    for (;;) pause();
}

#define CHECK(x) do { if (!(x)) { \
    fprintf(stderr, "search ring:%d: %s (%s)\n", __LINE__, #x, strerror(errno)); \
    finish(0); \
} } while (0)
#include "ring.h"

struct driver {
    struct region *region;
    int fd;
    unsigned enter_flags;
    struct bpf_object *object;
    struct bpf_link *link;
};

struct counts {
    uint64_t entries, submissions, pages, keys, tables, callbacks, idle;
};
_Static_assert(sizeof(struct counts) == 7 * 8, "counter ABI");

struct driver *open_search(const char *program, int fd, uint64_t size,
                           unsigned tables, unsigned flags, unsigned *jit)
{
    CHECK(getpid() == 1 && (flags <= 3 || flags == 5));
    struct driver *d = calloc(1, sizeof(*d));
    CHECK(d);
    *jit = setup(program).jited_prog_len;
    d->fd = ring;
    d->region = r;
    d->object = obj;
    d->link = attached;
    struct iovec iov[2 * LANES];
    for (unsigned i = 0; i < LANES; i++) {
        struct slot *s = &r->slots[i];
        s->page_addr = (uintptr_t)s->page;
        s->probe_addr = (uintptr_t)s->probe;
        s->fd = flags & 1 ? 0 : fd;
        s->gate_fd = -1;
        s->req.size = size;
        s->req.tables = tables;
        s->req.max_value = 4096;
        s->req.key_len = 8;
        iov[i * 2] = (struct iovec){ s->page, sizeof(s->page) };
        iov[i * 2 + 1] = (struct iovec){ s->probe, sizeof(s->probe) };
    }
    if (flags & 1)
        CHECK(syscall(SYS_io_uring_register, ring, IORING_REGISTER_FILES, &fd, 1) == 0);
    if (flags & 2)
        CHECK(syscall(SYS_io_uring_register, ring, IORING_REGISTER_BUFFERS, iov, LANES * 2) == 0);
    if (flags & 4) {
        struct io_uring_rsrc_update u = { .offset = ~0u, .data = ring };
        CHECK(syscall(SYS_io_uring_register, ring, IORING_REGISTER_RING_FDS, &u, 1) == 1);
        d->fd = u.offset;
        d->enter_flags = IORING_ENTER_REGISTERED_RING;
    }
    return d;
}

/* The guest owns the driver and mappings up to VM teardown. */
void search_batch(struct driver *d, const uint64_t *keys, uint64_t *answers,
                  unsigned n, struct counts *stats)
{
    CHECK(n && n <= LANES);
    struct region *region = d->region;
    region->count = n;
    region->started = region->done = region->steps = region->idle = 0;
    region->error = 0;
    region->staged = region->submits = 0;
    for (unsigned i = 0; i < n; i++) {
        struct slot *s = &region->slots[i];
        memcpy(s->req.key, &keys[i], 8);
        s->req.op = BEGIN;
        s->reads = s->completed = s->pages = s->tables = 0;
    }
    CHECK(syscall(SYS_io_uring_enter, d->fd, 0, 0, d->enter_flags, NULL, 0) == 0);
    CHECK(!region->error && region->done == (1u << n) - 1 && !region->staged);
    ++stats->entries;
    stats->submissions += region->submits;
    stats->callbacks += region->steps;
    stats->idle += region->idle;
    for (unsigned i = 0; i < n; i++) {
        const struct slot *s = &region->slots[i];
        CHECK(s->completed == s->reads && s->reads >= s->pages);
        CHECK((s->req.op == HIT && s->req.len == 4096) || s->req.op == MISS);
        answers[i] = s->req.op == HIT ? s->req.offset : 0;
        stats->pages += s->pages;
        stats->keys += s->reads - s->pages;
        stats->tables += s->tables;
    }
}
