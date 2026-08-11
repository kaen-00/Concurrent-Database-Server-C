CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -std=c11
LIBS    = -lpthread
TARGET  = db_server
SRCS    = db.c tx.c server.c
OBJS    = $(SRCS:.c=.o)

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) $^ -o $@ $(LIBS)

%.o: %.c db.h tx.h
	$(CC) $(CFLAGS) -c $< -o $@

clean:
	rm -f $(OBJS) $(TARGET) *.db *.wal

.PHONY: all clean
