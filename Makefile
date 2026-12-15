CC ?= cc
CFLAGS ?= -std=c11 -O2 -Wall -Wextra -Wpedantic

.PHONY: all clean test

all: race

race: race.c
	$(CC) $(CFLAGS) -o $@ $<

test: race
	bash tests/smoke.sh

clean:
	rm -f race
