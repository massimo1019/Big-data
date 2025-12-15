import socket
import threading

def handle_client(client_socket, clients):
    try:
        while True:
            data = client_socket.recv(1024)
            if not data:
                break
            message = data.decode('utf-8')
            print(f"Received: {message.strip()}")
            for client in clients:
                try:
                    client.send(data)
                except:
                    pass
    except Exception as e:
        print(f"Error: {e}")
    finally:
        if client_socket in clients:
            clients.remove(client_socket)
        client_socket.close()

def main():
    host = '0.0.0.0'
    port = 9999
    
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen(10)
    
    print(f'Listening on {host}:{port}')
    
    clients = []
    
    while True:
        try:
            client, addr = server.accept()
            print(f'Connection from {addr}')
            clients.append(client)
            thread = threading.Thread(target=handle_client, args=(client, clients))
            thread.daemon = True
            thread.start()
        except KeyboardInterrupt:
            print('\nShutting down...')
            break

if __name__ == '__main__':
    main()