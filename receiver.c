#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "msg.h"

#define PORT 9000
#define GROUP "239.1.1.1"

static uint64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts); // same clock as the publisher
    return ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

static int cmp_i64(const void *a, const void *b)
{
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

// latency samples (ns) collected over the current one-second window
static int64_t *lat;
static size_t lat_n, lat_cap;

static void lat_add(int64_t ns)
{
    if (lat_n == lat_cap) {
        size_t cap = lat_cap ? lat_cap * 2 : 4096;
        int64_t *p = realloc(lat, cap * sizeof(*p));
        if (!p)
            return; // out of memory: drop the sample rather than die
        lat = p;
        lat_cap = cap;
    }
    lat[lat_n++] = ns;
}

// nearest-rank percentile on a sorted array
static int64_t pct(double p)
{
    size_t i = (size_t)(p / 100.0 * (lat_n - 1) + 0.5);
    return lat[i];
}

static void lat_report(void)
{
    if (lat_n == 0)
        return;
    qsort(lat, lat_n, sizeof(*lat), cmp_i64);
    double sum = 0;
    for (size_t i = 0; i < lat_n; i++)
        sum += lat[i];
    printf("latency us: min %.1f avg %.1f p50 %.1f p99 %.1f p99.9 %.1f max %.1f\n",
           lat[0] / 1e3, sum / lat_n / 1e3, pct(50) / 1e3, pct(99) / 1e3,
           pct(99.9) / 1e3, lat[lat_n - 1] / 1e3);
    lat_n = 0;
}

enum mode { MODE_BLOCKING, MODE_EPOLL, MODE_SPIN };

static uint64_t expected = 1; // next seq we want to see
static uint64_t count;        // packets received this second
static uint64_t last_seq;     // most recent seq received
static time_t last;           // second of the last status line

// gap recovery over TCP, off unless --recover <publisher addr> is given
static int rec_enabled;
static struct in_addr rec_addr;
static int rec_fd = -1; // connected lazily, on the first gap

static int read_full(int fd, void *buf, size_t len)
{
    char *p = buf;
    while (len > 0) {
        ssize_t r = recv(fd, p, len, 0);
        if (r <= 0)
            return -1; // error, timeout, or the publisher hung up
        p += r;
        len -= r;
    }
    return 0;
}

static int write_full(int fd, const void *buf, size_t len)
{
    const char *p = buf;
    while (len > 0) {
        ssize_t r = send(fd, p, len, MSG_NOSIGNAL);
        if (r < 0)
            return -1;
        p += r;
        len -= r;
    }
    return 0;
}

static int rec_connect(void)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    // the live feed is stalled while we wait, so never wait long
    struct timeval tv = { .tv_sec = 1 };
    int on = 1;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
    struct sockaddr_in addr = { 0 };
    addr.sin_family = AF_INET;
    addr.sin_port = htons(RECOVERY_PORT);
    addr.sin_addr = rec_addr;
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    rec_fd = fd;
    return 0;
}

// one request/reply on the open connection; returns how many messages came
// back, or -1 if the connection failed
static int64_t rec_request(uint64_t start, uint64_t count)
{
    struct recovery_req req = { .start = start, .count = count };
    struct recovery_resp resp;
    if (write_full(rec_fd, &req, sizeof(req)) < 0 ||
        read_full(rec_fd, &resp, sizeof(resp)) < 0)
        return -1;

    uint64_t next = resp.start;
    struct msg chunk[256];
    for (uint64_t left = resp.count; left > 0;) {
        size_t n = left < 256 ? left : 256;
        if (read_full(rec_fd, chunk, n * sizeof(struct msg)) < 0)
            return -1;
        for (size_t i = 0; i < n; i++, next++) {
            if (chunk[i].seq != next) {
                printf("recovery: bad reply, expected seq %lu, got %lu\n",
                       next, chunk[i].seq);
                return -1;
            }
            // a recovered message would be handed on here, like a live one.
            // It is not a latency sample: it is late by design
        }
        left -= n;
    }
    return resp.count;
}

// fetch seqs start .. start + count - 1 from the publisher before going on.
// Synchronous: live packets queue in the socket buffer meanwhile, which keeps
// everything in order but delays them by the round trip
static void recover(uint64_t start, uint64_t count)
{
    uint64_t t0 = now_ns();
    int64_t got = -1;
    // two tries: a connection left over from a restarted publisher fails on
    // first use, and a fresh one then works
    for (int attempt = 0; attempt < 2 && got < 0; attempt++) {
        if (rec_fd < 0 && rec_connect() < 0)
            break;
        got = rec_request(start, count);
        if (got < 0) {
            close(rec_fd);
            rec_fd = -1;
        }
    }
    if (got < 0) {
        printf("recovery failed for seq %lu-%lu\n", start, start + count - 1);
        return;
    }
    printf("recovered %ld of %lu (seq %lu-%lu) in %.1f us\n", got, count, start,
           start + count - 1, (now_ns() - t0) / 1e3);
}

// per-packet work, shared by every receive mode
static void handle_msg(const struct msg *m)
{
    // timestamp as soon as the packet is in hand
    lat_add((int64_t)(now_ns() - m->send_time));
    count++;
    last_seq = m->seq;

    if (m->seq == expected) {
        expected++;
    } else if (m->seq > expected) {
        printf("gap: expected %lu, got %lu (%lu missing)\n",
               expected, m->seq, m->seq - expected);
        if (rec_enabled)
            recover(expected, m->seq - expected);
        expected = m->seq + 1;
    } else {
        printf("out of order: got %lu, expected %lu\n", m->seq, expected);
    }
}

// one status line per second; called after packets and on idle wakeups so the
// last second is reported even when traffic stops
static void tick(void)
{
    time_t now = time(NULL);
    if (now == last)
        return;
    if (count > 0) {
        printf("received %lu msgs, last seq %lu\n", count, last_seq);
        lat_report();
        count = 0;
    }
    last = now;
}

// blocking: recv sleeps until a packet arrives (or the 1s timeout fires)
static int run_blocking(int fd)
{
    struct timeval tv = { .tv_sec = 1 };
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) < 0) {
        perror("setsockopt SO_RCVTIMEO");
        return 1;
    }
    for (;;) {
        struct msg m;
        if (recv(fd, &m, sizeof(m), 0) == sizeof(m))
            handle_msg(&m);
        tick();
    }
}

// epoll: sleep in epoll_wait, then drain the socket until it is empty
static int run_epoll(int fd)
{
    int ep = epoll_create1(0);
    if (ep < 0) {
        perror("epoll_create1");
        return 1;
    }
    struct epoll_event ev = { .events = EPOLLIN, .data.fd = fd };
    if (epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev) < 0) {
        perror("epoll_ctl");
        return 1;
    }
    for (;;) {
        struct epoll_event events[1];
        int n = epoll_wait(ep, events, 1, 1000);
        if (n < 0 && errno != EINTR) {
            perror("epoll_wait");
            return 1;
        }
        if (n > 0) {
            for (;;) {
                struct msg m;
                ssize_t r = recv(fd, &m, sizeof(m), 0);
                if (r < 0)
                    break; // EAGAIN: drained
                if (r == sizeof(m))
                    handle_msg(&m);
            }
        }
        tick();
    }
}

// spin: never sleep, keep polling the non-blocking socket. Burns a whole core;
// pin it (e.g. taskset -c 3) for stable numbers
static int run_spin(int fd)
{
    for (;;) {
        struct msg m;
        ssize_t r = recv(fd, &m, sizeof(m), 0);
        if (r == sizeof(m))
            handle_msg(&m);
        else if (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("recv");
            return 1;
        }
        tick();
    }
}

static int set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        perror("fcntl O_NONBLOCK");
        return -1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    // --mode <blocking|epoll|spin>: how to wait for packets. Blocking by default.
    enum mode mode = MODE_BLOCKING;
    // --iface <addr>: join the group on the interface with this IPv4 address.
    // Loopback by default, to match the publisher
    const char *iface = "127.0.0.1";
    // --recover <addr>: on a gap, fetch the missing messages over TCP from the
    // publisher at this IPv4 address. Off by default
    const char *recover_host = NULL;
    static const struct option opts[] = {
        { "mode", required_argument, NULL, 'm' },
        { "iface", required_argument, NULL, 'i' },
        { "recover", required_argument, NULL, 'r' },
        { 0 }
    };
    int opt;
    while ((opt = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (opt) {
        case 'm':
            if (strcmp(optarg, "blocking") == 0)
                mode = MODE_BLOCKING;
            else if (strcmp(optarg, "epoll") == 0)
                mode = MODE_EPOLL;
            else if (strcmp(optarg, "spin") == 0)
                mode = MODE_SPIN;
            else
                goto usage;
            break;
        case 'i':
            iface = optarg;
            break;
        case 'r':
            recover_host = optarg;
            break;
        default:
            goto usage;
        }
    }
    if (optind != argc) {
    usage:
        fprintf(stderr, "usage: %s [--mode blocking|epoll|spin] [--iface <addr>] "
                        "[--recover <publisher addr>]\n", argv[0]);
        return 1;
    }

    if (recover_host) {
        if (inet_aton(recover_host, &rec_addr) == 0) {
            fprintf(stderr, "bad --recover address: %s\n", recover_host);
            return 1;
        }
        rec_enabled = 1;
    }

    struct in_addr if_addr;
    if (inet_aton(iface, &if_addr) == 0) {
        fprintf(stderr, "bad --iface address: %s\n", iface);
        return 1;
    }

    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return 1;
    }

    // let multiple receivers bind the same port
    int on = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on)) < 0) {
        perror("setsockopt SO_REUSEADDR");
        return 1;
    }

    struct sockaddr_in addr = { 0 };
    addr.sin_family = AF_INET;
    addr.sin_port = htons(PORT);
    addr.sin_addr.s_addr = htonl(INADDR_ANY); // listen on all interfaces

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }

    // join the multicast group on the chosen interface
    struct ip_mreq mreq = { 0 };
    mreq.imr_multiaddr.s_addr = inet_addr(GROUP);
    mreq.imr_interface = if_addr;
    if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
        perror("setsockopt IP_ADD_MEMBERSHIP");
        return 1;
    }

    if (mode != MODE_BLOCKING && set_nonblocking(fd) < 0)
        return 1;

    last = time(NULL);
    switch (mode) {
    case MODE_EPOLL:
        return run_epoll(fd);
    case MODE_SPIN:
        return run_spin(fd);
    default:
        return run_blocking(fd);
    }
}
