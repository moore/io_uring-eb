/* SPDX-License-Identifier: GPL-2.0-only */
/* The query worker is the only issuer. The program only reads from fixed
 * file 0. Keys are copied into the ring, never submitted as Rust pointers. */
#define _GNU_SOURCE
#include <stdlib.h>
#include "attach.h"

struct item {
    const unsigned char *key;
    uint64_t offset;
    uint32_t key_len, op, len, pages, keys, tables;
};
struct counts {
    uint32_t submits, callbacks, idle;
};
_Static_assert(sizeof(struct item) == 40 && LANES == 16, "Rust item ABI");
_Static_assert(sizeof(struct counts) == 12, "Rust counter ABI");

void ukv_close(struct ukv_ring *d)
{
    if (d->attached)
        bpf_link__destroy(d->attached);
    if (d->obj)
        bpf_object__close(d->obj);
    if (d->ring >= 0)
        close(d->ring);
    /* On a fatal mid-batch ring error, leave the scratch mapping alive
     * until exit. A canceled read can still be completing asynchronously. */
    if (d->r && d->r != MAP_FAILED && !d->r->count)
        munmap(d->r, REGION_BYTES);
    free(d);
}

/* Returns the actual JIT size, or a negative errno before listener ready. */
int ukv_open(const void *program, size_t bytes, int fd, uint64_t size,
             unsigned tables, unsigned max_value, struct ukv_ring **out)
{
    struct ukv_ring *d = calloc(1, sizeof(*d));
    if (!d)
        return -ENOMEM;
    struct bpf_prog_info info;
    int err = ukv_attach(d, NULL, program, bytes, 0, &info);
    if (!err && syscall(SYS_io_uring_register, d->ring, IORING_REGISTER_FILES, &fd, 1))
        err = -errno;
    if (err) {
        ukv_close(d);
        return err;
    }
    for (unsigned i = 0; i < LANES; ++i) {
        struct slot *s = &d->r->slots[i];
        s->page_addr = (uintptr_t)s->page;
        s->probe_addr = (uintptr_t)s->probe;
        s->fd = 0;
        s->gate_fd = -1;
        s->req.size = size;
        s->req.tables = tables;
        s->req.max_value = max_value;
    }
    *out = d;
    return info.jited_prog_len;
}

int ukv_lookup(struct ukv_ring *d, struct item *items, unsigned n, struct counts *counts)
{
    struct region *r = d->r;
    if (!n || n > LANES || r->count)
        return -EINVAL;
    r->started = r->done = r->steps = r->idle = 0;
    r->staged = r->submits = 0;
    r->error = 0;
    for (unsigned i = 0; i < n; ++i) {
        struct slot *s = &r->slots[i];
        const struct item *it = &items[i];
        if (!it->key_len || it->key_len > KEY_BYTES)
            return -EINVAL;
        memcpy(s->req.key, it->key, it->key_len);
        s->req.key_len = it->key_len;
        s->req.op = BEGIN;
        s->reads = s->completed = s->pages = s->tables = 0;
    }
    r->count = n;
    const unsigned all = (1u << n) - 1;
    int ret;
    do {
        ret = syscall(SYS_io_uring_enter, d->ring, 0, 0, 0, NULL, 0);
        /* Continue the same traversal on interruption. Never restart it. */
    } while (ret < 0 && errno == EINTR && !r->error && r->done != all);
    if (ret < 0 && errno != EINTR)
        return -errno;
    if (r->error || r->done != all || r->staged || !r->submits) {
        fprintf(stderr, "BPF lookup error=%d steps=%u started=%u done=%x\n",
                r->error, r->steps, r->started, r->done);
        return -EIO;
    }
    for (unsigned i = 0; i < n; ++i) {
        const struct slot *s = &r->slots[i];
        struct item *it = &items[i];
        if (s->completed != s->reads || s->pages > s->reads || s->reads > MAX_READS ||
            s->req.op < HIT || s->req.op > IO_ERROR)
            return -EIO;
        it->op = s->req.op;
        it->offset = s->req.offset;
        it->len = s->req.len;
        it->pages = s->pages;
        it->tables = s->tables;
        it->keys = s->reads - s->pages;
    }
    *counts = (struct counts){r->submits, r->steps, r->idle};
    r->count = 0;
    return 0;
}
