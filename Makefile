CC     = cc
CFLAGS = -std=gnu11 -O2 -g -Wall -Wextra

all: build/publisher build/receiver

build/publisher: publisher.c msg.h | build
	$(CC) $(CFLAGS) -pthread -o $@ publisher.c

build/receiver: receiver.c msg.h | build
	$(CC) $(CFLAGS) -o $@ receiver.c

build:
	mkdir -p build

clean:
	rm -rf build

.PHONY: all clean
