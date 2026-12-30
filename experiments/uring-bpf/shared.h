/* SPDX-License-Identifier: GPL-2.0-only */
#ifndef UKV_URING_BPF_SHARED_H
#define UKV_URING_BPF_SHARED_H

#include <linux/types.h>

#ifdef UKV_BENCH
#define SQ_COUNT 16u
#define LANE_BITS 4u
#else
#define SQ_COUNT 8u
#define LANE_BITS 1u
#endif
#define CQ_COUNT (2u * SQ_COUNT)
#define LANES (1u << LANE_BITS)
#define MAX_READS 1280u /* 8 tables * 14 pages * (1 page + 10 candidates) */
#define PAGE_BYTES 4096u
#define KEY_BYTES 256u
#define PROBE_BYTES 264u

enum action {
    BEGIN, PAGE, CANDIDATE, HIT, MISS, DELETED, CORRUPT, IO_ERROR
};

/* Also declared in search.rs. Every bit pattern is valid across completions. */
struct request {
    __u64 size, offset;
    __u32 tables, max_value, key_len, len, op, first;
    __u8 key[KEY_BYTES];
    __u64 cursor[9]; /* opaque lsm_reader::Cursor */
};
_Static_assert(sizeof(struct request) == 368, "Rust request size");
_Static_assert(__builtin_offsetof(struct request, cursor) == 296, "Rust cursor offset");

struct event {
    __u64 offset;
    __u32 len, op;
};

struct slot {
    struct request req;
    __u64 page_addr, probe_addr;
    __s32 fd, gate_fd;
    __u32 reads, completed;
    __s32 last_res;
    __u32 finish_step;
#ifdef UKV_SEARCH
    __u8 page[PAGE_BYTES] __attribute__((aligned(64)));
#else
    __u8 page[PAGE_BYTES];
#endif
    __u8 probe[PROBE_BYTES];
#ifdef UKV_BENCH
    __u32 pages, tables;
#else
    struct event trace[MAX_READS];
#endif
};

/* The BPF reader loads big-endian words directly from each index page. */
_Static_assert(__builtin_offsetof(struct slot, page) % 8 == 0, "aligned page");

/* The offsets come from io_uring_setup. The ring uses 16-byte CQEs. */
struct region {
    __u32 sq_tail, cq_head, cq_tail, cqes;
    __u32 count, started, done, steps;
    __s32 error;
    __u32 idle, return_one;
#ifdef UKV_GROUP
    __u32 staged, submits;
#endif
    struct slot slots[LANES];
};

_Static_assert(__builtin_offsetof(struct region, slots) % 8 == 0, "aligned slots");

struct iou_ctx {};
struct iou_loop_params { __u32 cq_wait_idx; };
struct bpf_link;
struct io_uring_bpf_ops {
    int (*loop_step)(struct iou_ctx *, struct iou_loop_params *);
    __u32 ring_fd;
    void *priv;
    struct bpf_link *link;
};
#endif
