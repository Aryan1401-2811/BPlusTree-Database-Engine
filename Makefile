CC ?= cc
CFLAGS ?= -O2 -std=c11 -Wall -Wextra -Wpedantic -Werror

SOURCES = Database.c Node.c Cursor.c

.PHONY: all clean

all: Database.out Server.out

Database.out: $(SOURCES) Database.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(SOURCES) $(LDFLAGS) -o $@

Database-server.o: Database.c Database.h
	$(CC) $(CPPFLAGS) $(CFLAGS) -Dmain=database_cli_main -c Database.c -o $@

Server.out: Server.c Node.c Cursor.c Database.h Database-server.o
	$(CC) $(CPPFLAGS) $(CFLAGS) -pthread Server.c Node.c Cursor.c Database-server.o $(LDFLAGS) -o $@

clean:
	rm -f Database.out Server.out Database-server.o