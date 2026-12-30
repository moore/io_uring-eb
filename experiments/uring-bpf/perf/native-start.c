/* SPDX-License-Identifier: GPL-2.0-only */
/* The native experiment calls this once, before parsing the database path,
 * opening sockets or creating threads. No setuid binaries or file caps. */
#define _GNU_SOURCE
#include <linux/capability.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <errno.h>

extern void fixture_preload(void);
extern void wide_preload(void);
extern void group_preload(void);

static void check(int ok, const char *what)
{
    if (!ok) {
        fprintf(stderr, "native startup: %s\n", what);
        exit(1);
    }
}

static const char *program_mode;

const char *native_start(const char *exe, int serving)
{
    struct __user_cap_header_struct h = { _LINUX_CAPABILITY_VERSION_3, 0 };
    struct __user_cap_data_struct caps[_LINUX_CAPABILITY_U32S_3] = {};
    const char *name = strrchr(exe, '/');
    name = name ? name+1 : exe;
    check(getuid() && getuid() == geteuid() && getgid() == getegid(),
          "run as an ordinary user");
    check(prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0, "no_new_privs");
    check(syscall(SYS_capget, &h, caps) == 0, "capget");
    unsigned mask = (1u << (CAP_BPF - 32)) | (1u << (CAP_PERFMON - 32));
    check(!(caps[0].permitted | (caps[1].permitted & ~mask)), "unexpected permitted capabilities");
    /* Desktop shells may inherit wake_alarm without permission to use it.
     * Nothing needs to survive exec, even during attachment. */
    caps[0].inheritable = caps[1].inheritable = 0;
    check(syscall(SYS_capset, &h, caps) == 0, "clear inherited capabilities");
    void (*attach)(void) = NULL;
    if (!strcmp(name, "kv-group")) {
        program_mode = "group";
        attach = group_preload;
    } else if (!strcmp(name, "kv-wide")) {
        program_mode = "16";
        attach = wide_preload;
    } else if (!strcmp(name, "kv-fixture")) {
        program_mode = "fixture";
        attach = fixture_preload;
    }
    if (attach) {
        check(serving, "eBPF only available for serve");
        if ((caps[1].effective & mask) != mask)
            fprintf(stderr, "native startup: missing CAP_BPF or CAP_PERFMON, checking attachment\n");
        attach();
    }
    /* Clear permitted, effective and inheritable capabilities. Losing the
     * latter two source sets also clears ambient capabilities. */
    memset(caps, 0, sizeof(caps));
    check(syscall(SYS_capset, &h, caps) == 0, "capset");
    check(syscall(SYS_capget, &h, caps) == 0, "verify capget");
    for (unsigned i=0; i < _LINUX_CAPABILITY_U32S_3; ++i)
        check(!(caps[i].effective | caps[i].permitted | caps[i].inheritable),
              "capabilities remained after setup");
    return program_mode;
}
