import socket
import os


# Note:
# I added type hints to method signatures for my own benefit, but commented them out before submitting the code
# to avoid any potential issues with the auto-grader.

class Client:
    # def __init__(self, host: str, port: int):
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.client_socket: socket.socket = None
        self.eof_token: str = None
        self.eof_token_size = 10
        self.buf_size = 1024
        # For details on the last_chunk attribute, see the receive_message_ending_with_token method.
        self.last_chunk = bytes()
        # Attribute cmd_num_args maps the available commands to their expected number of arguments.
        # This is helpful for validating commands.
        self.cmd_num_args = {
            "cd": 1,
            "mkdir": 1,
            "rm": 1,
            "ul": 1,
            "dl": 1,
            "wordcount": 1,
            "wordsort": 1,
            "search": 2,
            "split": 2,
            "exit": 0
        }

    def receive_message_ending_with_token(
        # self, active_socket: socket.socket, buffer_size: int, eof_token: str
        self, active_socket, buffer_size, eof_token
    ) -> bytearray:
        """
        Same implementation as in receive_message_ending_with_token() in server.py
        A helper method to receives a bytearray message of arbitrary size sent on the socket.
        This method returns the message WITHOUT the eof_token at the end of the last packet.
        :param active_socket: a socket object that is connected to the server
        :param buffer_size: the buffer size of each recv() call
        :param eof_token: a token that denotes the end of the message.
        :return: a bytearray message with the eof_token stripped from the end.
        """
        eof = eof_token.encode()
        # Initialize data with an empty bytearray.
        # We will add chunks of received bytes until the first occurrence of the EOF token to data and finally return it.
        data = bytearray()
        # self.last_chunk is the chunk of data appearing after the first EOF token in the last buffer of received bytes.
        # It is necessary to store last_chunk in case of two (or more) messages being received from the server in rapid succession.
        # In such cases, the first message (or the last part of the first message) and the first part of the second message
        # (or entire messages) might be received in the same buffer. A buffer could look like:
        #   buf_example_1 = "the last part of the first message.<EOF_TOKEN>The first part of the second message"
        #   buf_example_2 = "The first message.<EOF_TOKEN>The second message.<EOF_TOKEN>The first part of the third message"
        # After extracting the last part of the first message from buf_example_1, last_chunk will be:
        #   last_chunk = "The first part of the second message"
        # Note that last_chunk may itself contain one or more EOF tokens in case of receiving several messages in rapid succession
        # that are small enough to fit into a single buffer. For instance, after extracting the fist message from buf_example_2,
        # last_chunk will be:
        #   last_chunk = "The second message.<EOF_TOKEN>The first part of the third message"
        # In such cases, an entire message will be extracted from last_chunk without receiving any new bytes.
        try:
            i = self.last_chunk.index(eof)
            # EOF token found in last_chunk.
            # Add the part of last_chunk before the EOF token to data.
            data.extend(self.last_chunk[:i])
            # Set last_chunk to the part of last_chunk after the EOF token.
            self.last_chunk = self.last_chunk[i+len(eof):]
            # Now data contains all of the received bytes before an EOF token. Return it.
            return data
        except ValueError:
            # EOF token not found in last_chunk.
            # Add the entire last_chunk to data.
            data.extend(self.last_chunk)
            # We will update last_chunk before returning. We empty it here just in case of an exception happening before returning.
            self.last_chunk = bytes()
        while True:
            # Receive a chunk of bytes.
            chunk = active_socket.recv(buffer_size)
            if not chunk:
                # The server has closed the connection
                raise RuntimeError("Connection closed by the server")
            try:
                i = chunk.index(eof)
                # EOF token found in chunk.
                # Add the part of chunk before the EOF token to data.
                data.extend(chunk[:i])
                # Set last_chunk to the part of chunk after the EOF token.
                self.last_chunk = chunk[i+len(eof):]
                # Now data contains all of the received bytes before an EOF token. Return it.
                return data
            except ValueError:
                # EOF token not found in chunk.
                # Add the entire chunk to data.
                data.extend(chunk)

    # Note:
    # The initialize method does not need to take or return any arguments since
    # we already have self.host, self.port, self.client_socket, and self.eof_token.
    # We could use these attributes instead.

    # def initialize(self, host: str, port: int) -> tuple[socket.socket, str]:
    def initialize(self, host, port) -> tuple[socket.socket, str]:
        """
        1) Creates a socket object and connects to the server.
        2) receives the random token (10 bytes) used to indicate end of messages.
        3) Displays the current working directory returned from the server (output of get_working_directory_info() at the server).
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param host: the ip address of the server
        :param port: the port number of the server
        :return: the created socket object
        :return: the eof_token
        """
        # Create a socket and connect to the server
        client_socket = socket.socket()
        client_socket.connect((host, port))
        print(f"Connected to server at IP: {host} and Port: {port}")
        # Receive the EOF token
        eof_token_bytes = client_socket.recv(self.eof_token_size)
        if not eof_token_bytes:
            # The server has closed the connection
            raise RuntimeError("Connection closed by the server")
        eof_token_len = len(eof_token_bytes)
        if eof_token_len != self.eof_token_size:
            print(f"Unexpected EOF token size: expected {self.eof_token_size}, got {eof_token_len}")
        eof_token = eof_token_bytes.decode()
        print("Handshake Done. EOF is:", eof_token)
        # Receive and print the cwd info
        cwd_info = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(cwd_info.decode())
        # Return the client socket and the EOF token
        return (client_socket, eof_token)

    # Note:
    # The issue_* methods do not need to take the client_socket or eof_token arguments
    # since we already have self.client_socket and self.eof_token.
    # We could use these attributes instead.

    # def issue_cd(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_cd(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full cd command entered by the user to the server. The server changes its cwd accordingly and sends back
        the new cwd info.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        """
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())

    # def issue_mkdir(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_mkdir(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full mkdir command entered by the user to the server. The server creates the sub directory and sends back
        the new cwd info.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        """
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())

    # def issue_rm(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_rm(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full rm command entered by the user to the server. The server removes the file or directory and sends back
        the new cwd info.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        """
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())

    # def issue_ul(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_ul(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full ul command entered by the user to the server. Then, it reads the file to be uploaded as binary
        and sends it to the server. The server creates the file on its end and sends back the new cwd info.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        """
        # Read the file
        # We do this step first so that if there is an error, e.g. file not found, the method can return before sending the command.
        command_and_arg_list = command_and_arg.split()
        file_name = command_and_arg_list[1]
        try:
            with open(file_name, "rb") as f:
                file_content = f.read()
        except Exception as ex:
            print("Error reading file:", ex)
            return
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Send the file content
        file_content_and_eof = file_content + eof_token.encode()
        client_socket.sendall(file_content_and_eof)
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())

    # def issue_dl(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_dl(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full dl command entered by the user to the server. Then, it receives the content of the file via the
        socket and re-creates the file in the local directory of the client. Finally, it receives the latest cwd info from
        the server.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        """
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive the file content
        file_content = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        # Receive the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        response_str = response.decode()
        # Write the file if there was no error on the server side
        if not response_str.startswith("ERROR:"):
            command_and_arg_list = command_and_arg.split()
            # Take the base name of the file name argument to ensure that we have a simple file name without any directory separators.
            # For example, if the file name argument is "../foo/bar.txt", create a file named "bar.txt".
            file_name = os.path.basename(command_and_arg_list[1])
            try:
                with open(file_name, "wb") as f:
                    f.write(file_content)
            except Exception as ex:
                print("Error writing file:", ex)
        # Print the response
        print(response_str)

    # def issue_wordcount(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> int:
    def issue_wordcount(self, command_and_arg, client_socket, eof_token) -> int:
        """
        Sends the full wordcount command entered by the user to the server. Then, it receives the number of words in the file via the socket. Finally, it receives the latest cwd info from
        the server.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        :return: wordcount int
        """
        # Note: Returns -1 if the server response is invalid
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive, parse, and print the word count
        word_count = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        word_count_str = word_count.decode()
        try:
            word_count_int = int(word_count_str)
            print(word_count_int)
        except:
            print("Invalid word count:", word_count_str)
            word_count_int = -1
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())
        # Return the result
        return word_count_int

    # def issue_wordsort(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> list[str]:
    def issue_wordsort(self, command_and_arg, client_socket, eof_token) -> list[str]:
        """
        Sends the full wordsort command entered by the user to the server. Then, it receives the list of alphabetically sorted words via the
        socket. Finally, it receives the latest cwd info from the server.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        :return: list
        """
        # Note: Response list format: Words separated by whitespace, e.g. "alice bob"
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive, parse, and print the word list
        words = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        words_list = words.decode().split()
        print(words_list)
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())
        # Return the result
        return words_list

    # def issue_search(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> dict[str, int]:
    def issue_search(self, command_and_arg, client_socket, eof_token) -> dict[str, int]:
        """
        Sends the full search command entered by the user to the server. Then, it receives the dictionary of words their the number of matches i.e {  token1: 5, token2: 6, ...,} via the socket.
        Finally, it receives the latest cwd info from the server.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        :return: dict
        """
        # Note: Returns an empty dict if the server response is invalid
        # Note: Response dictionary format: Alternating words and counts separated by whitespace, e.g. "foo 4 bar 2"
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive, parse, and print the word-count dictionary
        words_counts = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        words_counts_str = words_counts.decode()
        words_counts_list = words_counts_str.split()
        words_counts_dict: dict[str, int] = {}
        valid = True
        if len(words_counts_list) % 2 != 0:
            print("Invalid search result:", words_counts_str)
            valid = False
        else:
            for i in range(0, len(words_counts_list), 2):
                word = words_counts_list[i]
                count_str = words_counts_list[i+1]
                try:
                    count = int(count_str)
                except:
                    print("Invalid search result:", words_counts_str)
                    valid = False
                    break
                words_counts_dict[word] = count
        if valid:
            print(words_counts_dict)
        else:
            words_counts_dict = {}
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())
        # Return the result
        return words_counts_dict

    # def issue_split(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> int:
    def issue_split(self, command_and_arg, client_socket, eof_token) -> int:
        """
        Sends the full split command entered by the user to the server. Then, save the splits into files with naming pattern filename}_split_{split number}.txt
        then receives the number of splits via the socket. Finally, it receives the latest cwd info from the server.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        :return: splitcount int
        """
        # Note: Returns -1 if the server response is invalid
        # Send the command
        command_and_arg_and_eof = command_and_arg + eof_token
        client_socket.sendall(command_and_arg_and_eof.encode())
        # Receive, parse, and print the split count
        split_count = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        split_count_str = split_count.decode()
        try:
            split_count_int = int(split_count_str)
            print(split_count_int)
        except:
            print("Invalid split count:", split_count_str)
            split_count_int = -1
        # Receive and print the response
        response = self.receive_message_ending_with_token(client_socket, self.buf_size, eof_token)
        print(response.decode())
        # Return the result
        return split_count_int

    # def issue_exit(self, command_and_arg: str, client_socket: socket.socket, eof_token: str) -> None:
    def issue_exit(self, command_and_arg, client_socket, eof_token) -> None:
        """
        Sends the full exit command entered by the user to the server. Then, close the client socket and  print message “the client has exited”.
        Use the helper method: receive_message_ending_with_token() to receive the message from the server.
        :param command_and_arg: full command (with argument) provided by the user.
        :param client_socket: the active client socket object.
        :param eof_token: a token to indicate the end of the message.
        :return:
        """
        try:
            # Try to send the command
            command_and_arg_and_eof = command_and_arg + eof_token
            client_socket.sendall(command_and_arg_and_eof.encode())
        except Exception as ex:
            # In case of an exception, ignore the error so that the user can exit the client app and wouldn't get stuck.
            print("Error sending the exit command:", ex)
        self.close_socket_quietly()
        print("Exiting the application.")

    def start(self) -> None:
        """
        1) Initialization
        2) Accepts user input and issue commands until exit.
        """

        # Initialize
        try:
            self.client_socket, self.eof_token = self.initialize(self.host, self.port)
        except Exception as ex:
            print("Error initializing:", ex)
            self.close_socket_quietly()
            print("Exiting the application.")
            return

        # App main loop
        while True:

            # Get user input
            # cmd_and_args will contain a command and its arguments (if any), stripped of whitespace.
            cmd_and_args: list[str] = []
            while not cmd_and_args:
                try:
                    inp = input("$ ")
                    cmd_and_args = inp.split()
                except Exception as ex:
                    print("Error reading user input:", ex)

            try:
                # Validate cmd_and_args
                cmd = cmd_and_args[0]
                if cmd not in self.cmd_num_args:
                    raise ValueError(f"Unknown command: {cmd}")
                expected_num_args = self.cmd_num_args[cmd]
                num_args = len(cmd_and_args) - 1
                if num_args != expected_num_args:
                    raise ValueError(f"Invalid number of arguments for command {cmd}: expected {expected_num_args}, got {num_args}")
                # Call the corresponding command function or exit
                cmd_and_args_str = " ".join(cmd_and_args)
                if cmd == "cd":
                    self.issue_cd(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "mkdir":
                    self.issue_mkdir(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "rm":
                    self.issue_rm(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "ul":
                    self.issue_ul(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "dl":
                    self.issue_dl(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "wordcount":
                    self.issue_wordcount(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "wordsort":
                    self.issue_wordsort(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "search":
                    self.issue_search(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "split":
                    self.issue_split(cmd_and_args_str, self.client_socket, self.eof_token)
                elif cmd == "exit":
                    self.issue_exit(cmd_and_args_str, self.client_socket, self.eof_token)
                    return
                else:
                    # Should not reach here since we've already validated the command, it's just for consistency.
                    raise ValueError(f"Unknown command: {cmd}")
            except Exception as ex:
                print(f"Error executing command {cmd}:", ex)

    def close_socket_quietly(self) -> None:
        """
        Closes the client socket and ignores any errors.
        """
        try:
            self.client_socket.close()
        except:
            pass

## Don't Modify Below ##
def run_client():
    HOST = "server"  # The server's hostname or IP address
    PORT = 65432  # The port used by the server

    client = Client(HOST, PORT)
    client.start()


if __name__ == "__main__":
    run_client()
