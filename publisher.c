#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "msg.h"

#define PORT 9000

// Sends messages to 127.0.0.1:9000 until you exit out of the process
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

    struct sockaddr_in dst = { 0 };
    dst.sin_family = AF_INET;
    dst.sin_port = htons(PORT);
    dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK); //  default 127.0.0.1

    const char *symbols[] = { "AAPL", "MSFT", "GOOG", "AMZN" };

    for (uint64_t seq = 1; ; seq++) {
        struct msg m = { 0 };
        m.seq = seq;
        strcpy(m.symbol, symbols[rand() % 4]);
        m.price = (100 + rand() % 100) * 10000; // random price

        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        m.send_time = ts.tv_sec * 1000000000ULL + ts.tv_nsec;

        sendto(fd, &m, sizeof(m), 0, (struct sockaddr *)&dst, sizeof(dst));

        usleep(1000000 / rate);
    }
}
