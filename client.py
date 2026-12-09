#!/usr/bin/env python3
"""Local TCP client (Python standard library only)."""
import argparse
import socket
import sys


def receive(stream, output):
    header = stream.readline(64)
    if not header.endswith(b'\n') or not header.startswith(b'OK '):
        raise ConnectionError('Missing or invalid response header')
    size = int(header[3:])
    if size < 0:
        raise ConnectionError('Invalid response length')
    while size:
        data = stream.read(min(size, 65536))
        if not data:
            raise ConnectionError('Incomplete response')
        output.write(data)
        size -= len(data)
    output.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('port', type=int, nargs='?', default=9000)
    args = parser.parse_args()
    try:
        with socket.create_connection(('127.0.0.1', args.port), timeout=10) as sock:
            sock.settimeout(None)
            with sock.makefile('rb') as stream:
                while True:
                    try:
                        line = input('db > ' if sys.stdin.isatty() else '')
                    except EOFError:
                        break
                    if len(line.encode()) > 1024 or '\0' in line:
                        print('Command too long or invalid.', file=sys.stderr)
                        continue
                    sock.sendall(line.encode() + b'\n')
                    receive(stream, sys.stdout.buffer)
                    if line.strip() == '.exit':
                        break
    except (OSError, ValueError, KeyboardInterrupt) as error:
        print(f'Client disconnected: {error}. If a commit was in flight, reconnect to verify it.', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
