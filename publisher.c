#include <arpa/inet.h>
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
    if (argc != 2) {
        fprintf(stderr, "usage: %s <msgs_per_sec>\n", argv[0]);
        return 1;
    }
    int rate = atoi(argv[1]);
    if (rate <= 0) {
        fprintf(stderr, "rate must be > 0\n");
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

    struct sockaddr_in dst = { 0 };
    dst.sin_family = AF_INET;
    dst.sin_port = htons(PORT);
    dst.sin_addr.s_addr = inet_addr(GROUP);

    const char *symbols[] = { "AAPL", "MSFT", "GOOG", "AMZN" };

    for (uint64_t seq = 1; ; seq++) {
        struct msg m = { 0 };
        m.seq = seq;
        strcpy(m.symbol, symbols[rand() % 4]);
        m.price = (100 + rand() % 100) * 10000; // random price

        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        m.send_time = ts.tv_sec * 1000000000ULL + ts.tv_nsec;

        if (sendto(fd, &m, sizeof(m), 0, (struct sockaddr *)&dst, sizeof(dst)) < 0) {
            perror("sendto");
            return 1;
        }

        usleep(1000000 / rate);
    }
}
