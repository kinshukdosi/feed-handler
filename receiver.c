#include <arpa/inet.h>
#include <stdio.h>
#include <sys/socket.h>
#include <time.h>

#include "msg.h"

#define PORT 9000
#define GROUP "239.1.1.1"

int main(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
        return 1;
    }

    /* let multiple receivers bind the same port */
    int on = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on)) < 0) {
        perror("setsockopt SO_REUSEADDR");
        return 1;
    }

    struct sockaddr_in addr = { 0 };
    addr.sin_family = AF_INET;
    addr.sin_port = htons(PORT);
    addr.sin_addr.s_addr = htonl(INADDR_ANY); /* listen on all interfaces */

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }

    /* join the multicast group on the default interface */
    struct ip_mreq mreq = { 0 };
    mreq.imr_multiaddr.s_addr = inet_addr(GROUP);
    mreq.imr_interface.s_addr = htonl(INADDR_ANY);
    if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
        perror("setsockopt IP_ADD_MEMBERSHIP");
        return 1;
    }

    uint64_t expected = 1; /* next seq we want to see */
    uint64_t count = 0;    /* packets received this second */
    time_t last = time(NULL);

    for (;;) {
        struct msg m;
        if (recv(fd, &m, sizeof(m), 0) != sizeof(m))
            continue;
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

        /* one status line per second */
        time_t now = time(NULL);
        if (now != last) {
            printf("received %lu msgs, last seq %lu\n", count, m.seq);
            count = 0;
            last = now;
        }
    }
}
