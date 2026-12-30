/* SPDX-License-Identifier: GPL-2.0-only */
/* One ring and one linked JIT program per test process. The caller
 * supplies CHECK and finish so attach failures always fail the test. */
#ifndef UKV_URING_BPF_RING_H
#define UKV_URING_BPF_RING_H
#include "attach.h"

/* Compatibility wrapper for the single-process lab drivers. The server
 * owns a separate ukv_ring per worker and propagates attach failures. */
static struct region *r;
static int ring;
static struct bpf_object *obj;
static struct bpf_link *attached;
static struct ukv_ring lab_ring;
#define verifier_log lab_ring.verifier_log

static struct bpf_prog_info setup_ring(const char *path, const void *bytes_in,
                                       size_t len, unsigned extra_flags)
{
    struct bpf_prog_info info;
    CHECK(!ukv_attach(&lab_ring, path, bytes_in, len, extra_flags, &info));
    r = lab_ring.r;
    ring = lab_ring.ring;
    obj = lab_ring.obj;
    attached = lab_ring.attached;
    return info;
}

static inline struct bpf_prog_info setup(const char *path)
{
    return setup_ring(path, NULL, 0, 0);
}
#endif
