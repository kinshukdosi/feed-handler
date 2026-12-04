#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <time.h>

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

int main(void)
{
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

    // join the multicast group on the default interface
    struct ip_mreq mreq = { 0 };
    mreq.imr_multiaddr.s_addr = inet_addr(GROUP);
    mreq.imr_interface.s_addr = htonl(INADDR_ANY);
    if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
        perror("setsockopt IP_ADD_MEMBERSHIP");
        return 1;
    }

    uint64_t expected = 1; // next seq we want to see
    uint64_t count = 0;    // packets received this second
    time_t last = time(NULL);

    for (;;) {
        struct msg m;
        if (recv(fd, &m, sizeof(m), 0) != sizeof(m))
            continue;
        // timestamp as soon as the packet is in hand
        lat_add((int64_t)(now_ns() - m.send_time));
        count++;

        if (m.seq == expected) {
            expected++;
        } else if (m.seq > expected) {
            printf("gap: expected %lu, got %lu (%lu missing)\n",
                   expected, m.seq, m.seq - expected);
            expected = m.seq + 1;
        } else {
            printf("out of order: got %lu, expected %lu\n", m.seq, expected);
        }

        // one status line per second
        time_t now = time(NULL);
        if (now != last) {
            printf("received %lu msgs, last seq %lu\n", count, m.seq);
            lat_report();
            count = 0;
            last = now;
        }
    }
}
