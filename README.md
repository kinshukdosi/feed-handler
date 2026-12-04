# feed-handler

A market data feed handler ingests raw market data from exchanges, and produces normalised data to be used for other systems e.g. trading strategies. Turns fast, sometimes out-of-order packets into a reliable view.

This project aims to build a low-latency feed handler in C.

It requires two programs, a publisher which sends a stream of fake stock prices over the network, and a receiver which reads them, checks that nothing went missing, and measures how long they took to arrive.

Build and run:

```
make
build/receiver                # terminal 1
build/publisher 10000         # terminal 2, 10000 msgs/sec
```

Benchmark (needs matplotlib for the plot):

```
python3 -m venv .venv
.venv/bin/pip install matplotlib
.venv/bin/python bench.py
```

Basics:

UDP sends a packet with no connection and no acknowledgement. If it's lost, then it's gone. This is simple and fast

TCP sets up a connection first and guarantees everything arrives in order, and resends anything that isn't acknowledged (slower than UDP).

----------------

Real exchanges use a multicast feed, used to send from one sender to multiple receivers at once

Techniques to receive packets:
1. Blocking, which puts a thread to sleep until a packet arrives
2. Epoll, which waits on many sockets at once and then reads the ready ones
3. Spin, a thread repeatedly checks for packets in a tight loop without sleeping

--------------------

Comparing receiver modes:

![Latency by percentile for each receive mode](plots/latency.png)

Spin wins here because it never sleeps, at the price of one CPU core at 100%

Epoll is no better than blocking because the receiver only has one socket. TODO: test multiple sockets and repeat experiments to measure epoll benefit

Limits: publisher and receiver both run on the same machine over loopback, so this measures the kernel's network stack, not a real network card

--------------------

Packet recovery:

When a packet is lost, the receiver can request it over TCP. The publisher keeps the last 65536 messages in a ring buffer.

