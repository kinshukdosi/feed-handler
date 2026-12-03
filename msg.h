#pragma once
#include <stdint.h>

// simple, fixed size 32 byte message
struct msg {
    uint64_t    seq; // 1, 2, 3, etc
    uint64_t    send_time; // time that publisher sends
    char        symbol[8]; // stock symbol, padded to 8 chars
    uint64_t    price; // price * 10000, stored as int
};
_Static_assert(sizeof(struct msg) == 32, "msg size");

