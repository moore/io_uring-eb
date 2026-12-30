/* SPDX-License-Identifier: GPL-2.0-only */
/* Linux v7.4 io_uring struct_ops ABI. The search itself is compiled from Rust. */
#include "shared.h"
#include <linux/io_uring.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

enum { REGION_MEM, REGION_CQ, REGION_SQ };
enum { CONTINUE, STOP };
enum { BAD_RING = 1, BAD_STATE, BAD_CQE, TOO_MANY_STEPS, BAD_ACTION, SUBMIT_FAILED };

extern __u8 *bpf_io_uring_get_region(struct iou_ctx *, __u32, unsigned long) __ksym;
extern int bpf_io_uring_submit_sqes(struct iou_ctx *, __u32) __ksym;
extern __u32 rust_next(struct request *, const __u64 *, const __u8 *);

/* A typed global subprogram lets the verifier check the transition once,
 * independently of which lane and CQ path led here. */
__noinline __u32 advance(struct slot *s __arg_nonnull)
{
    return rust_next(&s->req, (const __u64 *)s->page, s->probe);
}

static __always_inline int fail(struct region *r, int code)
{
    r->error = code;
    return STOP;
}

static __always_inline volatile __u32 *word(__u8 *rings, __u32 offset)
{
    /* The guest checks the actual offsets against these bounds at setup. */
    return (void *)(rings + (offset & 0x3fc));
}

/* Consume a single start or ready completion. Each lane can own at most
 * one read, staged or submitted. Only the grouped path defers submission. */
static __always_inline int process_one(struct iou_ctx *ctxp, struct region *r,
                                       __u8 *rings, struct io_uring_sqe *sq,
                                       __u32 *head, __u32 n)
{
    __u32 id;
    __s32 res = 0;
    __u64 tag = 0;
    int first = r->started < n;
    if (first) {
        id = r->started++;
    } else {
        barrier();
        struct io_uring_cqe *cqe = (void *)(rings + (r->cqes & 0x3f0)
                                             + (*head & (CQ_COUNT-1)) * 16);
        tag = cqe->user_data;
        res = cqe->res;
        id = tag & (LANES - 1);
        barrier();
        *head += 1;
        *word(rings, r->cq_head) = *head;
    }

    if (id >= n || (r->done & (1u << id)))
        return fail(r, BAD_CQE);
    struct slot *s = &r->slots[id & (LANES - 1)];
    struct request *q = &s->req;
    if (first) {
        if (q->op != BEGIN || s->reads || s->completed)
            return fail(r, BAD_STATE);
    } else {
        if (tag != ((__u64)s->reads << LANE_BITS | id) ||
            s->reads != s->completed + 1 || (q->op != PAGE && q->op != CANDIDATE))
            return fail(r, BAD_CQE);
        s->completed++;
        s->last_res = res;
        /* Each planned read is inside the validated immutable snapshot.
         * Never search stale bytes on EOF, a short read or an I/O error. */
        if (res < 0 || (__u32)res != q->len) {
            q->op = IO_ERROR;
            goto complete;
        }
    }

    /* Rust handles all comparisons on the retained page. It returns
     * here only to request I/O or finish the lookup. */
    __u32 op = advance(s);
    if (op == PAGE || op == CANDIDATE) {
        __u64 off = q->offset;
        __u32 len = q->len, i = s->reads;
        if (i >= MAX_READS || !len || (op == PAGE ? len != PAGE_BYTES : len > PROBE_BYTES)
            || off > q->size || len > q->size - off)
            return fail(r, BAD_ACTION);
#ifdef UKV_BENCH
        s->pages += op == PAGE;
        s->tables += op == PAGE && q->first;
#else
        s->trace[i] = (struct event){ off, len, op };
#endif
        s->reads = ++i;
        volatile __u32 *tailp = word(rings, r->sq_tail);
        __u32 tail = *tailp;
        struct io_uring_sqe *e = sq + (tail & (SQ_COUNT - 1));
        __builtin_memset(e, 0, sizeof(*e));
#ifdef UKV_FIXED_BUFFERS
        e->opcode = IORING_OP_READ_FIXED;
        e->buf_index = 2 * id + (op == CANDIDATE);
#else
        e->opcode = IORING_OP_READ;
#endif
#ifdef UKV_FIXED_FILE
        e->flags = IOSQE_FIXED_FILE;
#endif
        e->fd = s->fd;
        e->off = off;
#ifndef UKV_BENCH
        /* The overlap test withholds one real first page in a pipe. */
        if (i == 1 && s->gate_fd >= 0) {
            e->fd = s->gate_fd;
            e->off = ~0ULL;
        }
#endif
        e->addr = op == PAGE ? s->page_addr : s->probe_addr;
        e->len = len;
        e->user_data = ((__u64)i << LANE_BITS) | id;
        barrier();
        *tailp = tail + 1;
#ifdef UKV_GROUP
        ++r->staged;
#else
        if (bpf_io_uring_submit_sqes(ctxp, 1) != 1)
            return fail(r, SUBMIT_FAILED);
#endif
        return CONTINUE;
    }
    if (op < HIT || op > CORRUPT)
        return fail(r, BAD_ACTION);
complete:
    s->finish_step = r->steps;
    r->done |= 1u << id;
    return r->return_one || r->done == (1u << n) - 1 ? STOP : CONTINUE;
}

#if !defined(UKV_GROUP) || defined(UKV_SINGLE_STEP)
#define UKV_STEP_LIMIT 1
#elif !defined(UKV_STEP_LIMIT)
#define UKV_STEP_LIMIT LANES
#endif

SEC("struct_ops.s/loop_step")
int BPF_PROG(lookup_loop, struct iou_ctx *ctxp, struct iou_loop_params *lp)
{
    struct region *r = (void *)bpf_io_uring_get_region(ctxp, REGION_MEM, sizeof(*r));
    if (!r)
        return STOP;
    __u8 *rings = bpf_io_uring_get_region(ctxp, REGION_CQ, PAGE_BYTES);
    struct io_uring_sqe *sq = (void *)bpf_io_uring_get_region(ctxp, REGION_SQ,
                                                           SQ_COUNT * sizeof(*sq));
    if (!rings || !sq)
        return fail(r, BAD_RING);
    __u32 n = r->count;
    if (n == 0 || n > LANES || r->started > n)
        return fail(r, BAD_STATE);
    if (++r->steps > 4 * LANES * MAX_READS)
        return fail(r, TOO_MANY_STEPS);

    __u32 head = *word(rings, r->cq_head);
    /* Amortize the ring lookups over currently available work. Never wait
     * for another lane to fill a group. Keep the verifier bound explicit. */
#pragma clang loop unroll(disable)
    for (unsigned i = 0; i < UKV_STEP_LIMIT; ++i) {
        if (r->started == n && head == *word(rings, r->cq_tail)) {
            if (!i)
                r->idle++;
            break;
        }
        if (process_one(ctxp, r, rings, sq, &head, n) == STOP)
            return STOP;
#ifdef UKV_GROUP
        /* Submit when this wave runs out of ready work. A terminal CQE
         * can also trigger submission for other lanes. A cache hit may
         * complete inline, so check again within the same step budget.
         * If the CQ is empty the next iteration yields without spinning. */
        if (r->started == n && head == *word(rings, r->cq_tail) && r->staged) {
            __u32 count = r->staged;
            if (count > SQ_COUNT || bpf_io_uring_submit_sqes(ctxp, count) != (int)count)
                return fail(r, SUBMIT_FAILED);
            r->staged = 0;
            ++r->submits;
#ifdef UKV_YIELD_AFTER_SUBMIT
            break;
#endif
        }
#endif
    }
    lp->cq_wait_idx = head + (r->started == n);
    return CONTINUE;
}

SEC(".struct_ops.link")
struct io_uring_bpf_ops kv_ops = {
    .loop_step = (void *)lookup_loop,
};

char LICENSE[] SEC("license") = "GPL";
