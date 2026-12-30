/* SPDX-License-Identifier: GPL-2.0-only */
/* Shared setup for the experimental server, the search bench and fixtures. */
#ifndef UKV_URING_BPF_ATTACH_H
#define UKV_URING_BPF_ATTACH_H
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <linux/io_uring.h>
#include <bpf/libbpf.h>
#include <bpf/bpf.h>
#include "shared.h"

#define REGION_BYTES ((sizeof(struct region) + PAGE_BYTES - 1) & ~(size_t)(PAGE_BYTES - 1))

struct ukv_ring {
    struct region *r;
    int ring;
    struct bpf_object *obj;
    struct bpf_link *attached;
    char verifier_log[4 << 20];
};

/* Caller owns the partially initialized state on error. */
static inline int ukv_attach(struct ukv_ring *d, const char *path,
                             const void *bytes_in, size_t len, unsigned extra_flags,
                             struct bpf_prog_info *out)
{
#define REQUIRE(x) do { if (!(x)) { \
    int err = errno ? errno : EINVAL; \
    fprintf(stderr, "io_uring BPF setup: %s (%s)\n", #x, strerror(err)); \
    return -err; \
} } while (0)
    struct io_uring_params p = {
        .flags = IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_SINGLE_ISSUER |
                 IORING_SETUP_NO_SQARRAY | extra_flags,
    };
    d->ring = syscall(SYS_io_uring_setup, SQ_COUNT, &p);
    REQUIRE(d->ring >= 0);
    REQUIRE(p.sq_entries == SQ_COUNT && p.cq_entries == CQ_COUNT);
    REQUIRE((p.sq_off.tail & ~0x3fcU) == 0 && (p.cq_off.head & ~0x3fcU) == 0 &&
          (p.cq_off.tail & ~0x3fcU) == 0 && (p.cq_off.cqes & ~0x3f0U) == 0);
    size_t bytes = REGION_BYTES;
    d->r = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
    REQUIRE(d->r != MAP_FAILED);
    d->r->sq_tail = p.sq_off.tail;
    d->r->cq_head = p.cq_off.head;
    d->r->cq_tail = p.cq_off.tail;
    d->r->cqes = p.cq_off.cqes;
    struct io_uring_region_desc desc = {
        .user_addr = (uintptr_t)d->r,
        .size = bytes,
        .flags = IORING_MEM_REGION_TYPE_USER,
    };
    struct io_uring_mem_region_reg reg = { .region_uptr = (uintptr_t)&desc };
    REQUIRE(syscall(SYS_io_uring_register, d->ring, IORING_REGISTER_MEM_REGION, &reg, 1) == 0);

    d->obj = bytes_in ? bpf_object__open_mem(bytes_in, len, NULL)
                   : bpf_object__open_file(path, NULL);
    REQUIRE(d->obj != NULL);
    struct bpf_map *ops = bpf_object__find_map_by_name(d->obj, "kv_ops");
    REQUIRE(ops != NULL);
    size_t n;
    struct io_uring_bpf_ops *values = bpf_map__initial_value(ops, &n);
    REQUIRE(values != NULL && n == sizeof(*values));
    values->ring_fd = d->ring;
    struct bpf_program *prog = bpf_object__find_program_by_name(d->obj, "lookup_loop");
    REQUIRE(prog != NULL);
    REQUIRE(bpf_program__set_log_buf(prog, d->verifier_log, sizeof(d->verifier_log)) == 0);
    REQUIRE(bpf_program__set_log_level(prog, 4 /* BPF_LOG_STATS */) == 0);
    if (bpf_object__load(d->obj)) {
        size_t len = strnlen(d->verifier_log, sizeof(d->verifier_log));
        fprintf(stderr, "BPF verifier:\n%s\n", d->verifier_log + (len > 4000 ? len - 4000 : 0));
        return -(errno ? errno : EINVAL);
    }
    d->attached = bpf_map__attach_struct_ops(ops);
    REQUIRE(d->attached != NULL);
    struct bpf_prog_info info = {};
    __u32 sz = sizeof(info);
    REQUIRE(bpf_prog_get_info_by_fd(bpf_program__fd(prog), &info, &sz) == 0);
    REQUIRE(info.type == BPF_PROG_TYPE_STRUCT_OPS && info.jited_prog_len > 0);
    *out = info;
    return 0;
#undef REQUIRE
}
#endif
