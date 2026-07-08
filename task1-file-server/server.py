import socket
import random
from threading import Thread
import os
import shutil
from pathlib import Path
import time
import string
import re
import tempfile


# Note:
# I added type hints to method signatures for my own benefit, but commented them out before submitting the code
# to avoid any potential issues with the auto-grader.

class Server:
    # def __init__(self, host: str, port: int):
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.server_socket: socket.socket = None
        self.eof_token_size = 10
        self.buf_size = 1024
        # For details on the last_chunk attribute, see the receive_message_ending_with_token method.
        self.last_chunk = bytes()
        # Attribute cmd_num_args maps the available commands (excluding exit) to their expected number of arguments.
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
            "split": 2
        }

    def start(self) -> None:
        """
        1) Create server, bind and start listening.
        2) Accept client connections and serve the requested commands.

        Note: Use ClientThread for each client connection.
        """
        # Create a socket
        self.server_socket = socket.socket()
        # Bind the socket to the specified address and port
        self.server_socket.bind((self.host, self.port))
        # Listen for incoming connections
        self.server_socket.listen()
        print(f"Server listening on {self.host}:{self.port}")

        # App main loop
        while True:
            # Accept incoming connections
            client_socket, client_address = self.server_socket.accept()
            print(f"Accepted connection from {client_address}")
            # Create and start a ClientThread
            eof_token = self.generate_random_eof_token()
            clientThread = ClientThread(self, client_socket, client_address, eof_token)
            clientThread.start()

    # def get_working_directory_info(self, working_directory: str) -> str:
    def get_working_directory_info(self, working_directory) -> str:
        """
        Creates a string representation of a working directory and its contents.
        :param working_directory: path to the directory
        :return: string of the directory and its contents.
        """
        dirs = "\n-- " + "\n-- ".join(
            [i.name for i in Path(working_directory).iterdir() if i.is_dir()]
        )
        files = "\n-- " + "\n-- ".join(
            [i.name for i in Path(working_directory).iterdir() if i.is_file()]
        )
        dir_info = f"Current Directory: {working_directory}:\n|{dirs}{files}"
        return dir_info

    def generate_random_eof_token(self) -> str:
        """Helper method to generates a random token that starts with '<' and ends with '>'.
        The total length of the token (including '<' and '>') should be 10.
        Examples: '<1f56xc5d>', '<KfOVnVMV>'
        return: the generated token.
        """
        # Allowed chars are ASCII letters and digits, i.e. [A-Za-z0-9]
        allowed_chars = string.ascii_letters + string.digits
        random_str_size = self.eof_token_size - 2
        random_str = "".join(random.choices(allowed_chars, k=random_str_size))
        eof_token = f"<{random_str}>"
        return eof_token

    def receive_message_ending_with_token(
        # self, active_socket: socket.socket, buffer_size: int, eof_token: str
        self, active_socket, buffer_size, eof_token
    ) -> bytearray:
        """
        Same implementation as in receive_message_ending_with_token() in client.py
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
        # It is necessary to store last_chunk in case of two (or more) messages being sent to the server in rapid succession.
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
                # The client has closed the connection
                raise RuntimeError("Connection closed by the client")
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
    # If we moved the handle_* methods to ClientThread, then these methods wouldn't need to take the
    # current_working_directory, service_socket, or eof_token arguments and we could use the class
    # attributes instead.

    # def handle_cd(self, current_working_directory: str, new_working_directory: str) -> str:
    def handle_cd(self, current_working_directory, new_working_directory) -> str:
        """
        Handles the client cd commands. Reads the client command and changes the current_working_directory variable
        accordingly. Returns the absolute path of the new current working directory.
        :param current_working_directory: string of current working directory
        :param new_working_directory: name of the sub directory or '..' for parent
        :return: absolute path of new current working directory
        """
        new_cwd = os.path.abspath(os.path.join(current_working_directory, new_working_directory))
        if not os.path.isdir(new_cwd):
            raise ValueError("Directory does not exist")
        return new_cwd

    # def handle_mkdir(self, current_working_directory: str, directory_name: str) -> None:
    def handle_mkdir(self, current_working_directory, directory_name) -> None:
        """
        Handles the client mkdir commands. Creates a new sub directory with the given name in the current working directory.
        :param current_working_directory: string of current working directory
        :param directory_name: name of new sub directory
        """
        dir_path = os.path.abspath(os.path.join(current_working_directory, directory_name))
        # Assuming that mkdir is similar to the Unix mkdir command without the -p option, i.e. it only makes a single
        # directory. If we want the mkdir command to create all intermediate directories, it's easy: just change
        # `os.mkdir(dir_path)` to `os.makedirs(dir_path)`.
        os.mkdir(dir_path)

    # def handle_rm(self, current_working_directory: str, object_name: str) -> None:
    def handle_rm(self, current_working_directory, object_name) -> None:
        """
        Handles the client rm commands. Removes the given file or sub directory. Uses the appropriate removal method
        based on the object type (directory/file).
        :param current_working_directory: string of current working directory
        :param object_name: name of sub directory or file to remove
        """
        # In addition to files and directories, I've also considered links.
        object_path = os.path.abspath(os.path.join(current_working_directory, object_name))
        if not os.path.exists(object_path):
            raise ValueError("Object does not exist")
        elif os.path.isdir(object_path):
            shutil.rmtree(object_path)
        elif os.path.isfile(object_path):
            os.remove(object_path)
        elif os.path.islink(object_path):
            os.unlink(object_path)
        else:
            raise RuntimeError("Unknown object type")

    def handle_ul(
        # self, current_working_directory: str, file_name: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, service_socket, eof_token
    ) -> None:
        """
        Handles the client ul commands. First, it reads the payload, i.e. file content from the client, then creates the
        file in the current working directory.
        Use the helper method: receive_message_ending_with_token() to receive the message from the client.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be created.
        :param service_socket: active socket with the client to read the payload/contents from.
        :param eof_token: a token to indicate the end of the message.
        """
        file_content = self.receive_message_ending_with_token(service_socket, self.buf_size, eof_token)
        # Take the base name of file_name to ensure that we have a simple file name without any directory separators.
        # For example, if file_name is "../foo/bar.txt", create a file named "bar.txt" in the cwd.
        file_basename = os.path.basename(file_name)
        file_path = os.path.abspath(os.path.join(current_working_directory, file_basename))
        with open(file_path, "wb") as f:
            f.write(file_content)

    def handle_dl(
        # self, current_working_directory: str, file_name: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, service_socket, eof_token
    ) -> None:
        """
        Handles the client dl commands. First, it loads the given file as binary, then sends it to the client via the
        given socket.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be sent to client
        :param service_socket: active service socket with the client
        :param eof_token: a token to indicate the end of the message.
        """
        file_path = os.path.abspath(os.path.join(current_working_directory, file_name))
        try:
            with open(file_path, "rb") as f:
                file_content = f.read()
        except Exception as ex:
            # Send an empty message to signal the end of execution.
            # The client can tell an error from an empty file by checking the response that will be sent after
            # executing every command (see ClientThread.run_loop; error responses start with "ERROR:").
            service_socket.sendall(eof_token.encode())
            raise ex
        file_content_and_eof = file_content + eof_token.encode()
        service_socket.sendall(file_content_and_eof)

    def handle_wordcount(
        # self, current_working_directory: str, file_name: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, service_socket, eof_token
    ) -> None:
        """
        Handles the wordcount commands. First, it opens the file and perform unique listing for words and count them,  then sends the count of unique words to the client via the given socket.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be sent to client
        :param splitlist: list of split words
        :param service_socket: active service socket with the client
        :param eof_token: a token to indicate the end of the message.
        """
        file_path = os.path.abspath(os.path.join(current_working_directory, file_name))
        try:
            with open(file_path, "r") as f:
                file_content = f.read()
        except Exception as ex:
            # Send an empty message to signal the end of execution.
            service_socket.sendall(eof_token.encode())
            raise ex
        unique_words = list(set(file_content.split()))
        unique_words_count_and_eof = str(len(unique_words)) + eof_token
        service_socket.sendall(unique_words_count_and_eof.encode())

    def handle_wordsort(
        # self, current_working_directory: str, file_name: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, service_socket, eof_token
    ) -> None:
        """
        Handles the wordsort commands. First, it opens the file and perform unique listing for words then sort them,  then sends the list of alphabetically sorted words via the
        to the client via the given socket.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be sent to client
        :param splitlist: list of split words
        :param service_socket: active service socket with the client
        :param eof_token: a token to indicate the end of the message.
        """
        file_path = os.path.abspath(os.path.join(current_working_directory, file_name))
        try:
            with open(file_path, "r") as f:
                file_content = f.read()
        except Exception as ex:
            # Send an empty message to signal the end of execution.
            service_socket.sendall(eof_token.encode())
            raise ex
        unique_words = list(set(file_content.split()))
        unique_words.sort()
        # Response list format: Words separated by a space, e.g. "alice bob"
        result_and_eof = " ".join(unique_words) + eof_token
        service_socket.sendall(result_and_eof.encode())

    def handle_search(
        # self, current_working_directory: str, file_name: str, wordslist: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, wordslist, service_socket, eof_token
    ) -> None:
        """
        Handles the search  commands. First, it opens the file and  perform search, then sends  the dictionary of words with their the number of case-insensitive matches i.e {  token1: 5, token2: 6, ...,}. to the client via the given socket.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be sent to client
        :param wordslist: list of search words
        :param service_socket: active service socket with the client
        :param eof_token: a token to indicate the end of the message.
        """
        # Note: The func doc says the search should be case-insensitive, but a clarification post on
        # the forum (https://moodle.concordia.ca/moodle/mod/forum/discuss.php?d=1089848#p1944600)
        # stated: "All of the file operations (search, split, wordcount, wordsort) are case sensitive."
        # This implementation follows the clarification post and is case-sensitive.
        file_path = os.path.abspath(os.path.join(current_working_directory, file_name))
        try:
            with open(file_path, "r") as f:
                file_content = f.read()
        except Exception as ex:
            # Send an empty message to signal the end of execution.
            service_socket.sendall(eof_token.encode())
            raise ex
        file_words = file_content.split()
        search_words = wordslist.split(",")
        words_counts = {w: 0 for w in search_words}
        for w in file_words:
            if w in words_counts:
                words_counts[w] += 1
        # Response dictionary format: Alternating words and counts separated by a space, e.g. "foo 4 bar 2"
        result_list: list[str] = []
        for w in search_words:
            result_list.append(w)
            result_list.append(str(words_counts[w]))
        result_and_eof = " ".join(result_list) + eof_token
        service_socket.sendall(result_and_eof.encode())

    def handle_split(
        # self, current_working_directory: str, file_name: str, splitlist: str, service_socket: socket.socket, eof_token: str
        self, current_working_directory, file_name, splitlist, service_socket, eof_token
    ) -> None:
        """
        Handles the split  commands. First, it opens the file and perform search, then save the splits into files with naming pattern {filename}_split_{split number}.txt
        then sends the number of splits to the client via the given socket.
        :param current_working_directory: string of current working directory
        :param file_name: name of the file to be sent to client
        :param splitlist: list of split words
        :param service_socket: active service socket with the client
        :param eof_token: a token to indicate the end of the message.
        """
        file_path = os.path.abspath(os.path.join(current_working_directory, file_name))
        try:
            with open(file_path, "r") as f:
                file_content = f.read()
        except Exception as ex:
            # Send an empty message to signal the end of execution.
            service_socket.sendall(eof_token.encode())
            raise ex
        seps = splitlist.split(",")
        seps_escaped = [re.escape(sep) for sep in seps]
        # Sort separators by length in descending order to match longer separators first.
        seps_escaped.sort(key=len, reverse=True)
        pattern = "|".join(seps_escaped)
        splits = re.split(pattern, file_content)
        # Take the base name of file_name to ensure that we have a simple file name without any directory separators.
        # For example, if file_name is "../foo/bar.txt", create split files named "bar_split_N.txt" in the cwd.
        # The instructions for the pattern of split file names were not completely clear, but I'm assuming a naming pattern
        # that considers the file extensions. For example:
        #   - "foo.md" -> "foo_split_N.md"
        #   - "bar.txt" -> "bar_split_N.txt"
        #   - "baz" -> "baz_split_N"
        # I'm also assuming that the number sequence (N) starts at 1.
        basename, ext = os.path.splitext(os.path.basename(file_name))
        for i, split in enumerate(splits):
            split_file_name = f"{basename}_split_{i+1}{ext}"
            split_file_path = os.path.abspath(os.path.join(current_working_directory, split_file_name))
            try:
                with open(split_file_path, "w") as f:
                    f.write(split)
            except Exception as ex:
                # Send an empty message to signal the end of execution.
                service_socket.sendall(eof_token.encode())
                raise ex
        splits_count_and_eof = str(len(splits)) + eof_token
        service_socket.sendall(splits_count_and_eof.encode())


class ClientThread(Thread):
    def __init__(
        self,
        server: Server,
        service_socket: socket.socket,
        address: str,
        eof_token: str,
    ):
        Thread.__init__(self)
        self.server_obj = server
        self.service_socket = service_socket
        self.address = address
        self.eof_token = eof_token
        self.cwd: str = None
        self.temp_dir: tempfile.TemporaryDirectory[str] = None

    # def run(self) -> None:
    def run(self):
        print("Connection from : ", self.address)
        # Initialize
        try:
            # Send random EOF token
            self.service_socket.sendall(self.eof_token.encode())
            # Establish working directory for current client
            # If env var USE_TEMP_DIR is set to 1, set cwd to a temp dir that will be removed when closing the connection;
            # this way we don't make a mess testing the project. Otherwise, set cwd to the OS cwd.
            if os.environ.get("USE_TEMP_DIR") == "1":
                self.temp_dir = tempfile.TemporaryDirectory()
                self.cwd = self.temp_dir.name
            else:
                self.cwd = os.getcwd()
            # Sleep for 1 second (to conform to the flowchart in the assignment PDF)
            time.sleep(1)
            # Send cwd info
            cwd_info_and_eof = self.server_obj.get_working_directory_info(self.cwd) + self.eof_token
            self.service_socket.sendall(cwd_info_and_eof.encode())
        except Exception as ex:
            print("Error initializing:", ex)
            print("Terminating connection:", self.address)
            self.cleanup_quietly()
            return
        # Run the thread main loop
        try:
            self.run_loop()
        except Exception as ex:
            # In case of any unhandled exception, print the error message and terminate.
            print("Fatal error:", ex)
        # Terminate
        print("Terminating connection:", self.address)
        self.cleanup_quietly()

    def run_loop(self) -> None:
        """
        In a loop:
        1. Receive a command
        2. If the command is exit, return (which will result in the termination of the connection)
        3. Execute the command
        4. Sleep for 1 second
        5. Send the cwd info (prepended with an error message, if one occurred during the command execution)
        """
        # Thread main loop
        while True:
            # Get the command and arguments and call the corresponding method
            cmd_and_args_bytearray = self.server_obj.receive_message_ending_with_token(self.service_socket, self.server_obj.buf_size, self.eof_token)
            cmd_and_args = cmd_and_args_bytearray.decode().split()
            # If the command is exit, return
            if cmd_and_args and cmd_and_args[0] == "exit":
                print("Connection closed from:", self.address)
                return
            # response will contain:
            #   1. An error message starting with "ERROR:", if an error occurred during the command execution
            #   2. The cwd info
            #   3. The EOF token
            # A response starting with "ERROR:" indicates an error in the execution of the command.
            response = ""
            try:
                self.exec_cmd(cmd_and_args)
            except Exception as ex:
                response += f"ERROR: {ex}\n"
            response += self.server_obj.get_working_directory_info(self.cwd) + self.eof_token
            # Sleep for 1 second
            time.sleep(1)
            # Send the response
            self.service_socket.sendall(response.encode())

    def exec_cmd(self, cmd_and_args: list[str]) -> None:
        """
        Executes the command.
        """
        # Validate cmd_and_args
        if not cmd_and_args:
            raise ValueError("Empty command")
        cmd = cmd_and_args[0]
        if cmd not in self.server_obj.cmd_num_args:
            raise ValueError(f"Unknown command: {cmd}")
        expected_num_args = self.server_obj.cmd_num_args[cmd]
        num_args = len(cmd_and_args) - 1
        if num_args != expected_num_args:
            raise ValueError(f"Invalid number of arguments for command {cmd}: expected {expected_num_args}, got {num_args}")
        # Call the corresponding method
        if cmd == "cd":
            new_cwd = self.server_obj.handle_cd(self.cwd, cmd_and_args[1])
            self.cwd = new_cwd
        elif cmd == "mkdir":
            self.server_obj.handle_mkdir(self.cwd, cmd_and_args[1])
        elif cmd == "rm":
            self.server_obj.handle_rm(self.cwd, cmd_and_args[1])
        elif cmd == "ul":
            self.server_obj.handle_ul(self.cwd, cmd_and_args[1], self.service_socket, self.eof_token)
        elif cmd == "dl":
            self.server_obj.handle_dl(self.cwd, cmd_and_args[1], self.service_socket, self.eof_token)
        elif cmd == "wordcount":
            self.server_obj.handle_wordcount(self.cwd, cmd_and_args[1], self.service_socket, self.eof_token)
        elif cmd == "wordsort":
            self.server_obj.handle_wordsort(self.cwd, cmd_and_args[1], self.service_socket, self.eof_token)
        elif cmd == "search":
            self.server_obj.handle_search(self.cwd, cmd_and_args[1], cmd_and_args[2], self.service_socket, self.eof_token)
        elif cmd == "split":
            self.server_obj.handle_split(self.cwd, cmd_and_args[1], cmd_and_args[2], self.service_socket, self.eof_token)
        else:
            # Should not reach here since we've already validated the command, it's just for consistency.
            raise ValueError(f"Unknown command: {cmd}")

    def cleanup_quietly(self) -> None:
        """
        Closes the service socket and removes the temp dir, if one was created.
        Ignores any errors.
        """
        try:
            self.service_socket.close()
        except:
            pass
        if self.temp_dir is not None:
            try:
                self.temp_dir.cleanup()
            except:
                pass

def run_server():
    HOST = "0.0.0.0"
    PORT = 65432

    server = Server(HOST, PORT)
    server.start()


if __name__ == "__main__":
    run_server()
