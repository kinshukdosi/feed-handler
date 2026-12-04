#include <arpa/inet.h>
#include <getopt.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "msg.h"

#define PORT 9000
#define GROUP "239.1.1.1"

// Sends messages to multicast group 239.1.1.1:9000 until you exit out of the process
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
