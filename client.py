import ipaddress
import socket

from protocol import recv_message, send_message
from queries import REJECTION_MESSAGE, SUPPORTED_QUERIES, match_query

CONNECT_TIMEOUT_SECONDS = 10
ANSWER_TIMEOUT_SECONDS = 120


def ask_ip():
    #Prompt until the user enters a valid IPv4 address.
    while True:
        raw = input("Enter the server IP address: ").strip()
        try:
            return str(ipaddress.IPv4Address(raw))
        except ValueError:
            print(f"Error: '{raw}' is not a valid IPv4 address (example: 34.9.7.243).")


def ask_port():
    while True:
        raw = input("Enter the server port number: ").strip()
        if raw.isdigit() and 1 <= int(raw) <= 65535:
            return int(raw)
        print(f"Error: '{raw}' is not a valid port. Enter a whole number from 1 to 65535.")


def connect(ip, port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(CONNECT_TIMEOUT_SECONDS)
    try:
        sock.connect((ip, port))
        sock.settimeout(ANSWER_TIMEOUT_SECONDS)
        return sock
    except socket.timeout:
        print(f"Error: connection to {ip}:{port} timed out. Check the IP, port and firewall rules.")
    except ConnectionRefusedError:
        print(f"Error: connection to {ip}:{port} was refused. Is the server running?")
    except OSError as e:
        print(f"Error: could not connect to {ip}:{port}: {e}")
    sock.close()
    return None


def print_menu():
    print("\nSupported queries (type or paste one exactly):")
    for qid, text in SUPPORTED_QUERIES.items():
        print(f"  {qid}. {text}")
    print("Type 'quit' to exit.\n")


def main():
    sock = None
    while sock is None:
        ip = ask_ip()
        port = ask_port()
        sock = connect(ip, port)

    print(f"Connected to {ip}:{port}.")
    print_menu()

    with sock:
        while True:
            text = input("Query: ").strip()
            if text.lower() == "quit":
                print("Closing connection. Goodbye!")
                break
            if not text:
                continue

            query_id = match_query(text)
            if query_id is None:
                # Rejected locally: the server is never contacted.
                print(REJECTION_MESSAGE)
                print_menu()
                continue

            try:
                send_message(sock, {"query_id": query_id, "query": SUPPORTED_QUERIES[query_id]})
                print("Waiting for the server (it may need to contact both houses' databases)...")
                reply = recv_message(sock)
            except socket.timeout:
                print("Error: the server did not answer in time.")
                continue
            except (OSError, ValueError) as e:
                print(f"Error: lost connection to the server: {e}")
                break

            if reply is None:
                print("The server closed the connection.")
                break
            if reply.get("status") != "ok":
                print(f"Server error: {reply.get('message', 'unknown error')}")
                continue

            print("\n" + "=" * 72)
            print(reply["answer"])
            print("=" * 72 + "\n")


if __name__ == "__main__":
    main()
