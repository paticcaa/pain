// Loopback tests run several copies of the installed binary as one Linux user.
// Give each simulated machine its own passwd home and abstract socket namespace.
// network.py uses real accounts and network namespaces without this fixture.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pwd.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

static void set_home(struct passwd* user) {
    char* home = getenv("TEST_ACCOUNT");
    if (user && user->pw_uid == geteuid() && home) {
        user->pw_dir = home;
    }
}

// getent and the Rust process use the two variants of the same lookup.
struct passwd* getpwuid(uid_t uid) {
    typeof(getpwuid)* lookup = dlsym(RTLD_NEXT, "getpwuid");
    struct passwd* user = lookup(uid);
    set_home(user);
    return user;
}

int getpwuid_r(uid_t uid, struct passwd* entry, char* buf, size_t len, struct passwd** out) {
    typeof(getpwuid_r)* lookup = dlsym(RTLD_NEXT, "getpwuid_r");
    int rc = lookup(uid, entry, buf, len, out);
    if (!rc) {
        set_home(*out);
    }
    return rc;
}

int bind(int fd, const struct sockaddr* address, socklen_t len) {
    static const char name[] = "\0pain.pctl.daemon";
    typeof(bind)* real_bind = dlsym(RTLD_NEXT, "bind");
    const struct sockaddr_un* socket = (const struct sockaddr_un*)address;
    const char* home = getenv("TEST_ACCOUNT");
    if (home && address->sa_family == AF_UNIX && len == offsetof(struct sockaddr_un, sun_path) + sizeof(name) - 1 &&
        !memcmp(socket->sun_path, name, sizeof(name) - 1)) {
        struct sockaddr_un local = {.sun_family = AF_UNIX};
        size_t n = strlen(home);
        if (n >= sizeof(local.sun_path)) {
            abort();
        }
        memcpy(local.sun_path + 1, home, n);
        return real_bind(fd, (struct sockaddr*)&local, offsetof(struct sockaddr_un, sun_path) + 1 + n);
    }
    return real_bind(fd, address, len);
}
