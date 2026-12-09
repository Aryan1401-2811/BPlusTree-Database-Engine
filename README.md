# B+ Tree Database Engine

A lightweight database engine written in C that uses B+ trees to efficiently store, search and manage records. It supports persistent disk storage, transactions, memory management and concurrent client connections.

## Features

- B+ tree indexing with automatic splitting, merging and rebalancing.
- Insert, select, update, delete and range queries.
- Persistent storage using 4 KB pages.
- LRU buffer pool for efficient memory management.
- Transactions with commit, rollback and write-ahead logging (WAL).
- Crash recovery and database integrity checks.
- Multithreaded TCP server supporting up to 32 concurrent clients.

## Getting Started

Requires GCC or Clang, Make and Python 3. Supports macOS and Linux.

Clone and compile the project:

```bash
git clone https://github.com/Aryan1401-2811/BPlusTree-Database-Engine.git
cd BPlusTree-Database-Engine
make
```

### Standalone Mode

```bash
./Database.out example.db
```

### Client-Server Mode

Start the server:

```bash
./Server.out example.db 9000
```

Connect from another terminal:

```bash
python3 client.py 9000
```

## Supported Commands

| Command | Description |
|---|---|
| `insert 1 alice alice@example.com` | Insert a record |
| `select` | Display all records |
| `select where id = 1` | Search by ID |
| `select where id between 1 and 10` | Range query |
| `select count(*)` | Count records |
| `update 1 alice new@example.com` | Update a record |
| `delete 1` | Delete a record |
| `BEGIN` | Start a transaction |
| `COMMIT` | Commit changes |
| `ROLLBACK` | Discard changes |
| `.btree` | Display the B+ tree |
| `.stats` | Display database statistics |
| `.check` | Check database integrity |
| `.exit` | Exit the session |

The database currently supports a fixed schema consisting of ID, username and email through a simplified SQL-like interface.

## Technologies

C, Python, B+ Trees, POSIX Threads, TCP/IP Sockets and Make.
