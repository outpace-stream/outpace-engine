/*
 * Load liboutpace_engine.so as a host program would, and check its whole life: bad settings,
 * start, health, a client that leaves, stop and a second start.
 *
 * Usage: smoke_library <library> <empty-directory> [port]
 *
 * SIGPIPE keeps its default action here, so an engine that raised it would end this program.
 */
#include <arpa/inet.h>
#include <dlfcn.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "../../crates/engine-ffi/include/outpace_engine.h"

static char error[512];

#define CHECK(condition)                                                                   \
    do {                                                                                   \
        if (!(condition)) {                                                                \
            fprintf(stderr, "line %d: %s: %s\n", __LINE__, #condition, error);              \
            exit(1);                                                                       \
        }                                                                                  \
    } while (0)

static int dial(int port) {
    struct sockaddr_in address = {.sin_family = AF_INET, .sin_port = htons(port)};
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd >= 0 && connect(fd, (struct sockaddr *)&address, sizeof address) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int healthy(int port) {
    static const char request[] = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    char reply[1024] = {0};
    size_t length = 0;
    ssize_t count;
    int fd = dial(port);
    if (fd < 0)
        return 0;
    if (write(fd, request, sizeof request - 1) < 0)
        return 0;
    while (length < sizeof reply - 1 && (count = read(fd, reply + length, sizeof reply - 1 - length)) > 0)
        length += count;
    close(fd);
    return strncmp(reply, "HTTP/1.1 200", 12) == 0;
}

/*
 * Ask for more than the socket buffers hold, read nothing, half-close, then reset. The engine is
 * then blocked writing to a connection that its peer had closed, which is what raises SIGPIPE.
 */
static void leave_early(int port) {
    static const char request[] = "GET /properties HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n";
    struct linger reset = {.l_onoff = 1, .l_linger = 0};
    for (int i = 0; i < 5; i++) {
        int fd = dial(port);
        CHECK(fd >= 0);
        for (int j = 0; j < 200; j++)
            CHECK(send(fd, request, sizeof request - 1, MSG_NOSIGNAL) > 0);
        usleep(100 * 1000);
        shutdown(fd, SHUT_WR);
        usleep(20 * 1000);
        setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof reset);
        close(fd);
        usleep(20 * 1000);
    }
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: %s <library> <empty-directory> [port]\n", argv[0]);
        return 2;
    }
    const char *directory = argv[2];
    int port = argc > 3 ? atoi(argv[3]) : 16880;
    char settings[2048], log[1024];
    snprintf(log, sizeof log, "%s/engine.log", directory);
    snprintf(settings, sizeof settings,
             "http.bind=127.0.0.1:%d\nbroadcast.ingest.rtmp.bind=127.0.0.1:%d\n"
             "engine.data_dir=%s/data\nstore.cache.dir=%s/cache\npeer.inbound.enabled=false\n"
             "peer.seeding.enabled=false\npeer.port_mapping.enabled=false\n",
             port, port + 1, directory, directory);

    void *library = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!library) {
        fprintf(stderr, "dlopen: %s\n", dlerror());
        return 1;
    }
#define LOAD(name) __typeof__(&outpace_##name) name = (__typeof__(&outpace_##name))dlsym(library, "outpace_" #name); CHECK(name)
    LOAD(abi_version);
    LOAD(version);
    LOAD(start);
    LOAD(stop);
    LOAD(running);

    struct sigaction before[NSIG], after;
    for (int i = 1; i < NSIG; i++)
        sigaction(i, NULL, &before[i]);

    CHECK(abi_version() == OUTPACE_ABI_VERSION);
    printf("outpace %s\n", version());
    CHECK(!running());
    CHECK(stop(error, sizeof error) == OUTPACE_NOT_RUNNING);
    CHECK(start(NULL, "no.such=1", log, error, sizeof error) == OUTPACE_ERROR);
    CHECK(strstr(error, "no.such"));
    CHECK(!healthy(port)); /* nothing else may answer for the engine */

    for (int round = 0; round < 2; round++) {
        CHECK(start(NULL, settings, log, error, sizeof error) == OUTPACE_OK);
        CHECK(error[0] == 0 && running() && healthy(port));
        CHECK(start(NULL, settings, log, error, sizeof error) == OUTPACE_ALREADY_RUNNING);
        leave_early(port);
        CHECK(healthy(port));
        CHECK(stop(error, sizeof error) == OUTPACE_OK);
        CHECK(!running() && !healthy(port));
    }

    char proxied[2200];
    snprintf(proxied, sizeof proxied, "%sproxy.url=socks5://127.0.0.1:1\nproxy.mode=on\n", settings);
    CHECK(start(NULL, proxied, log, error, sizeof error) == OUTPACE_ERROR);
    CHECK(strstr(error, "proxy"));

    for (int i = 1; i < NSIG; i++) {
        if (sigaction(i, NULL, &after) == 0 && after.sa_handler != before[i].sa_handler) {
            fprintf(stderr, "signal %d has another handler now\n", i);
            return 1;
        }
    }
    dlclose(library);
    puts("the library started, served, stopped and restarted");
    return 0;
}
