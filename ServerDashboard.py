import argparse
import os
import socket
import threading

import file_transfer
from ReportGenerator import Report_Generator
from server_logs import Logs
from ServerHandler import UserHandler

RECEIVED_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ReceivedFiles")





class Server_Dashboard(UserHandler):
    
    
    def __init__(self, ServerIP=None, ServerPort=None, maxHostgroup=10, verbose=False):
        super().__init__(ServerIP, ServerPort, maxHostgroup, verbose)
        self.verbose = verbose

        self.Reporter = Report_Generator()
        self.Logger_server_Dashboard = Logs()
        self.Logger_server_Dashboard.LogEngine("FileServer", "Server_Dashboard")
        
        
    def server_details(self):
        """Fetches and logs server details such as hostname, IP, and port."""
        try:
            host_name = socket.gethostname()
            if self.ServerIP is None:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    sock.connect(('8.8.8.8', 80))  # Dummy IP to get the local IP
                    self.ServerIP = sock.getsockname()[0]

            if self.ServerPort is None:
                self.ServerPort = self.check_for_port('localhost', 8000, 8500)

            server_info = f"""
--------------------------------------------------------------------
[-] Hostname: {host_name} 
[-] IP: {self.ServerIP}       
[-] Port: {self.ServerPort}
[-] Share IP and port with the client
--------------------------------------------------------------------
"""
            self.Logger_server_Dashboard.LogsMessages(server_info, message_type="info", verbose=self.verbose)

        except Exception as e:
            self.Logger_server_Dashboard.LogsMessages(f"[!] Unable to get Hostname and IP: {str(e)}", message_type="critical", verbose=self.verbose)
     

    def ServerHandler(self, ClientConn, ClientInfo):
        """Handles the communication with the client and initiates file transfer."""
        try:
            # ClientConn: <socket.socket fd=6, family=2, type=1, proto=0, laddr=('192.168.1.121', 8000), raddr=('192.168.1.121', 42952)>
            # ClientInfo: ('192.168.1.121', 42952)
            
            # verify_connection returns the per-connection record (or False).
            # Use that local value -- never a shared instance attribute -- so
            # concurrent client threads cannot clobber each other's negotiated
            # application/user.
            conn_info = self.verify_connection(ClientConn, ClientInfo)
            if conn_info:
                self.Logger_server_Dashboard.LogsMessages(f"[+] Connection Established with {ClientInfo}", message_type="info", verbose=self.verbose)

                # A client whose negotiated application is "sender" now
                # uploads a file; receive it with the length-prefixed protocol.
                application = conn_info.get("User Application")
                if application == "sender":
                    dest_path, received = file_transfer.recv_file(ClientConn, RECEIVED_DIR)
                    self.Logger_server_Dashboard.LogsMessages(
                        f"[+] Received file '{dest_path}' ({received} bytes) from {ClientInfo}",
                        message_type="info", verbose=self.verbose
                    )
                else:
                    # The legacy TCP server only ingests uploads ("sender"); it
                    # does not serve files to a client that connected as a
                    # "receiver" (or any other application). Rather than leaving
                    # such a client blocked on recv until it times out, log the
                    # unsupported request and close the connection promptly.
                    self.Logger_server_Dashboard.LogsMessages(
                        f"[!] Application '{application}' is not served by the legacy TCP server; "
                        f"closing connection with {ClientInfo}",
                        message_type="warning", verbose=self.verbose
                    )
                    try:
                        ClientConn.close()
                    except OSError:
                        pass


        except Exception as e:
            self.Logger_server_Dashboard.LogsMessages(f"[!] Error in Handling a server - ServerHandler: {e}", message_type="error", verbose=self.verbose)


    def StartServer(self):
        try:
            while True:
                try:
                    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
                        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # Allow address reuse
                        server.bind((self.ServerIP, self.ServerPort))
                        server.listen(5)
                        self.Logger_server_Dashboard.LogsMessages(f"[*] Listening on {self.ServerIP}:{self.ServerPort}", message_type="info", verbose=self.verbose)
    
                        while True:
                            client_socket, addr = server.accept()
                            self.Logger_server_Dashboard.LogsMessages(f"[+] Accepted connection from {addr}", message_type="info", verbose=self.verbose)
                            # Serve each client on its own thread so the
                            # single-threaded handshake cannot block others.
                            worker = threading.Thread(
                                target=self.ServerHandler,
                                args=(client_socket, addr),
                                daemon=True,
                            )
                            worker.start()
                except OSError as bind_error:
                    if bind_error.errno == 98:  # Address already in use
                        self.Logger_server_Dashboard.LogsMessages(f"[!] Port {self.ServerPort} in use. Trying next available port.", message_type="warning", verbose=self.verbose)
                        self.ServerPort = self.check_for_port(self.ServerIP, self.ServerPort + 1, 8500)
                    else:
                        raise
        except Exception as e:
            self.Logger_server_Dashboard.LogsMessages(f"[!] Error in Starting a Server - StartServer: {e}", message_type="error", verbose=self.verbose)














def main(argv=None):
    parser = argparse.ArgumentParser(description="File-sharing TCP server dashboard.")
    parser.add_argument("--ip", default=None,
                        help="IP to bind. Default: auto-detect the LAN IP.")
    parser.add_argument("--port", type=int, default=None,
                        help="Port to bind. Default: first free port in 8000-8500.")
    parser.add_argument("--quiet", action="store_true",
                        help="Suppress console output (logs still written to files).")
    args = parser.parse_args(argv)

    server_dashboard = Server_Dashboard(
        ServerIP=args.ip,
        ServerPort=args.port,
        verbose=not args.quiet,
    )

    # Display server details (hostname, IP, and port)
    server_dashboard.server_details()

    # Start the server to listen for file transfer requests
    server_dashboard.StartServer()


if __name__ == "__main__":
    main()
