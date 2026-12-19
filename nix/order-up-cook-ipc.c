/* The proxy needs the host network namespace. Scope abstract Unix sockets to this session. */
#include <linux/landlock.h>
#include <stdio.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

int main(int argc, char **argv) {
    const struct landlock_ruleset_attr rules = {
        .scoped = LANDLOCK_SCOPE_ABSTRACT_UNIX_SOCKET | LANDLOCK_SCOPE_SIGNAL,
    };
    if (argc < 2) return 1;
    int fd = syscall(SYS_landlock_create_ruleset, &rules, sizeof(rules), 0);
    if (fd < 0 || prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0 ||
        syscall(SYS_landlock_restrict_self, fd, 0) < 0) {
        perror("order-up-cook: cannot isolate session IPC");
        return 1;
    }
    close(fd);
    /* Close every descriptor >= 3 (including --overlay-src /proc/self/fd/N handles). */
    if (syscall(SYS_close_range, 3U, ~0U, 0U) < 0) {
        perror("order-up-cook: cannot close inherited descriptors");
        return 1;
    }
    execv(argv[1], argv + 1);
    perror("order-up-cook: cannot start provider");
    return 1;
}
