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

// TCP gap recovery. The publisher keeps its most recent messages and serves
// them on this port. Like struct msg, fields are in host byte order: both ends
// are assumed to be the same kind of machine.
#define RECOVERY_PORT 9001

// receiver -> publisher: "resend seqs start .. start + count - 1"
struct recovery_req {
    uint64_t    start;
    uint64_t    count;
};

// publisher -> receiver: the part of the range it still has, followed by
// count struct msgs. Anything older than the publisher's buffer is gone, so
// start can be later than requested and count can be smaller, down to 0
struct recovery_resp {
    uint64_t    start;
    uint64_t    count;
};

