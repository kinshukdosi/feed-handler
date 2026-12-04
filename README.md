# feed-handler

A market data feed handler ingests raw market data from exchanges, and produces normalised data to be used for other systems e.g. trading strategies. Turns fast, sometimes out-of-order packets into a reliable view.

This project aims to build a low-latency feed handler in C.

It requires two programs, a publisher which sends a stream of fake stock prices over the network, and a receiver which reads them, checks that nothing went missing, and measures how long they took to arrive.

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

<img width="1350" height="750" alt="image" src="https://github.com/user-attachments/assets/51551ab3-e2d4-41a9-b5a2-e23784ebaa57" />
