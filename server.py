"""
server.py - CECS 327 Assignment 8: TCP server for distributed IoT queries.

Builds on the Assignment 5/6 TCP server:
  * listens on a TCP port (from config.json, or asked at startup),
  * handles each client in its own thread and many queries per connection,
  * re-validates every request (only the 3 supported queries are processed),
  * answers each query by combining data from House A's and House B's
    databases (see query_engine.py) and sends back one final answer.

Run:  python server.py            (uses config.json in this folder)
      python server.py my.json    (uses another config file)
"""

import json
import socket
import sys
import threading
import time
from pathlib import Path

from protocol import recv_message, send_message
from queries import REJECTION_MESSAGE, SUPPORTED_QUERIES, match_query
from query_engine import QueryEngine


def load_config(path):
    path = Path(path)
    if not path.exists():
        sys.exit(f"Config file {path} not found. Copy config.example.json to config.json and fill it in.")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def ask_port(default):
    while True:
        raw = input(f"Enter the port number to listen on [{default}]: ").strip() or str(default)
        if raw.isdigit() and 1024 <= int(raw) <= 65535:
            return int(raw)
        print("Error: invalid port. Please enter a whole number from 1024 to 65535.")


def handle_client(conn, addr, engine):
    who = f"{addr[0]}:{addr[1]}"
    print(f"[+] Client connected: {who}")
    with conn:
        while True:
            try:
                request = recv_message(conn)
            except (OSError, ValueError) as e:
                print(f"[!] {who}: connection problem: {e}")
                break
            if request is None:
                print(f"[-] Client disconnected: {who}")
                break

            # Never trust the network: validate again on the server side.
            query_id = request.get("query_id")
            if query_id not in SUPPORTED_QUERIES or match_query(request.get("query", "")) != query_id:
                send_message(conn, {"status": "error", "message": REJECTION_MESSAGE})
                print(f"    {who}: rejected unsupported request {request!r}")
                continue

            print(f"    {who}: query {query_id}: {SUPPORTED_QUERIES[query_id]}")
            started = time.time()
            try:
                answer = engine.run(query_id)
                send_message(conn, {"status": "ok", "query_id": query_id, "answer": answer})
                print(f"    {who}: answered query {query_id} in {time.time() - started:.1f}s")
                print("\n".join("      | " + line for line in answer.splitlines()))
            except Exception as e:   # report the problem instead of crashing the server
                print(f"[!] {who}: query {query_id} failed: {e!r}")
                try:
                    send_message(conn, {"status": "error", "message": f"Server failed to process the query: {e}"})
                except OSError:
                    break


def main():
    config = load_config(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).with_name("config.json"))
    engine = QueryEngine(config)
    srv = config.get("server", {})
    port = srv.get("port") or ask_port(5050)
    host = srv.get("host", "0.0.0.0")

    print(f"Local database : {engine.sources['local'].house} ({engine.sources['local'].owner})")
    print(f"Peer database  : {engine.sources['peer'].house} ({engine.sources['peer'].owner})")

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server_sock.bind((host, port))
    except OSError as e:
        sys.exit(f"Error: could not bind to port {port}: {e}")
    server_sock.listen(5)
    print(f"Server listening on {host}:{port}. Press Ctrl+C to stop.\n")

    try:
        while True:
            conn, addr = server_sock.accept()
            threading.Thread(target=handle_client, args=(conn, addr, engine), daemon=True).start()
    except KeyboardInterrupt:
        print("\nServer shutting down.")
    finally:
        server_sock.close()


if __name__ == "__main__":
    main()
