#include <arpa/inet.h>
#include <getopt.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "msg.h"

#define PORT 9000
#define GROUP "239.1.1.1"

// the last RING_SIZE messages, kept for gap recovery. Indexed by seq & mask,
// so a slot is overwritten RING_SIZE messages later
#define RING_SIZE (1 << 16) // 65536 msgs, 2 MiB
static struct msg ring[RING_SIZE];
static uint64_t ring_last; // highest seq stored, 0 before the first
static pthread_mutex_t ring_lock = PTHREAD_MUTEX_INITIALIZER;

static void ring_put(const struct msg *m)
{
    pthread_mutex_lock(&ring_lock);
    ring[m->seq & (RING_SIZE - 1)] = *m;
    ring_last = m->seq;
    pthread_mutex_unlock(&ring_lock);
}

static int read_full(int fd, void *buf, size_t len)
{
    char *p = buf;
    while (len > 0) {
        ssize_t r = recv(fd, p, len, 0);
        if (r <= 0)
            return -1; // error, or the client hung up
        p += r;
        len -= r;
    }
    return 0;
}

static int write_full(int fd, const void *buf, size_t len)
{
    const char *p = buf;
    while (len > 0) {
        // MSG_NOSIGNAL: a client that hangs up mid-reply must not SIGPIPE us
        ssize_t r = send(fd, p, len, MSG_NOSIGNAL);
        if (r < 0)
            return -1;
        p += r;
        len -= r;
    }
    return 0;
}

// one thread per connected receiver: answer resend requests until it hangs up
static void *serve_client(void *arg)
{
    int fd = (int)(intptr_t)arg;
    // header plus the most a reply can hold, so each reply is one send
    char *buf = malloc(sizeof(struct recovery_resp) + RING_SIZE * sizeof(struct msg));
    if (!buf) {
        close(fd);
        return NULL;
    }
    struct recovery_req req;
    while (read_full(fd, &req, sizeof(req)) == 0) {
        struct recovery_resp resp = { 0 };
        struct msg *out = (struct msg *)(buf + sizeof(resp));

        // copy under the lock, send outside it, so a slow client never
        // holds up the publish loop for longer than a memcpy
        pthread_mutex_lock(&ring_lock);
        uint64_t oldest = ring_last >= RING_SIZE ? ring_last - RING_SIZE + 1 : 1;
        uint64_t lo = req.start > oldest ? req.start : oldest;
        uint64_t hi = req.count == 0 || req.start + req.count - 1 < req.start
                          ? 0 // empty request, or the range overflows
                          : req.start + req.count - 1;
        if (hi > ring_last)
            hi = ring_last; // can't resend what hasn't been published yet
        if (hi >= lo) {
            resp.start = lo;
            resp.count = hi - lo + 1;
            for (uint64_t s = lo; s <= hi; s++)
                out[s - lo] = ring[s & (RING_SIZE - 1)];
        }
        pthread_mutex_unlock(&ring_lock);

        memcpy(buf, &resp, sizeof(resp));
        if (write_full(fd, buf, sizeof(resp) + resp.count * sizeof(struct msg)) < 0)
            break;
    }
    free(buf);
    close(fd);
    return NULL;
}

static void *recovery_server(void *arg)
{
    int lfd = (int)(intptr_t)arg;
    for (;;) {
        int fd = accept(lfd, NULL, NULL);
        if (fd < 0) {
            perror("accept");
            continue;
        }
        // replies are small and latency matters: don't let Nagle hold them
        int on = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
        pthread_t t;
        if (pthread_create(&t, NULL, serve_client, (void *)(intptr_t)fd) != 0) {
            close(fd);
            continue;
        }
        pthread_detach(t);
    }
    return NULL;
}

// listen for recovery connections on the same interface we multicast on
static int start_recovery_server(struct in_addr if_addr)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) {
        perror("socket");
        return -1;
    }
    int on = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    struct sockaddr_in addr = { 0 };
    addr.sin_family = AF_INET;
    addr.sin_port = htons(RECOVERY_PORT);
    addr.sin_addr = if_addr;
    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(lfd, 16) < 0) {
        perror("recovery bind/listen");
        close(lfd);
        return -1;
    }
    pthread_t t;
    if (pthread_create(&t, NULL, recovery_server, (void *)(intptr_t)lfd) != 0) {
        fprintf(stderr, "pthread_create failed\n");
        close(lfd);
        return -1;
    }
    pthread_detach(t);
    return 0;
}

// Sends messages to multicast group 239.1.1.1:9000 until you exit out of the
// process, and resends recent ones on request over TCP port 9001
int main(int argc, char **argv)
{
    // --drop-rate <p>: probability (0.0 to 1.0) of deliberately not sending a
    // message, to simulate packet loss. Off (0) by default.
    double drop_rate = 0.0;
    // --iface <addr>: send the multicast out the interface with this IPv4
    // address. Loopback by default, so a local test stays off the real network
    // (sending out Wi-Fi made sendto block for ~100ms when the send buffer filled)
    const char *iface = "127.0.0.1";
    static const struct option opts[] = {
        { "drop-rate", required_argument, NULL, 'd' },
        { "iface", required_argument, NULL, 'i' },
        { 0 }
    };
    int opt;
    while ((opt = getopt_long(argc, argv, "", opts, NULL)) != -1) {
        switch (opt) {
        case 'd': {
            char *end;
            drop_rate = strtod(optarg, &end);
            if (*end != '\0' || drop_rate < 0.0 || drop_rate > 1.0) {
                fprintf(stderr, "drop-rate must be between 0 and 1\n");
                return 1;
            }
            break;
        }
        case 'i':
            iface = optarg;
            break;
        default:
            goto usage;
        }
    }
    if (argc - optind != 1) {
usage:
        fprintf(stderr, "usage: %s [--drop-rate <0..1>] [--iface <addr>] <msgs_per_sec>\n", argv[0]);
        return 1;
    }
    int rate = atoi(argv[optind]);
    if (rate <= 0) {
        fprintf(stderr, "rate must be > 0\n");
        return 1;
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

    unsigned char ttl = 1; // stay on the local subnet
    unsigned char loop = 1; // deliver to receivers on this host too
    if (setsockopt(fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl)) < 0 ||
        setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop)) < 0) {
        perror("setsockopt");
        return 1;
    }
    if (setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &if_addr, sizeof(if_addr)) < 0) {
        perror("setsockopt IP_MULTICAST_IF");
        return 1;
    }

    if (start_recovery_server(if_addr) < 0)
        return 1;

    struct sockaddr_in dst = { 0 };
    dst.sin_family = AF_INET;
    dst.sin_port = htons(PORT);
    dst.sin_addr.s_addr = inet_addr(GROUP);

    const char *symbols[] = { "AAPL", "MSFT", "GOOG", "AMZN" };
    srand48(time(NULL)); // separate generator from rand(), so drops don't change the prices

    for (uint64_t seq = 1; ; seq++) {
        struct msg m = { 0 };
        m.seq = seq;
        strcpy(m.symbol, symbols[rand() % 4]);
        m.price = (100 + rand() % 100) * 10000; // random price

        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        m.send_time = ts.tv_sec * 1000000000ULL + ts.tv_nsec;

        // keep it for recovery even if the "network" loses it below
        ring_put(&m);

        // simulate loss: skip the send but still use up the seq number, so
        // the receiver sees a gap
        if (drop_rate > 0.0 && drand48() < drop_rate) {
            usleep(1000000 / rate);
            continue;
        }

        if (sendto(fd, &m, sizeof(m), 0, (struct sockaddr *)&dst, sizeof(dst)) < 0) {
            perror("sendto");
            return 1;
        }

        usleep(1000000 / rate);
    }
}
