# Use your base image (e.g., Ubuntu)
FROM dsd_task2:latest

# Install SSH server
RUN apt-get update && apt-get install -y openssh-server

# Create .ssh directory for root and set permissions
RUN mkdir -p /root/.ssh && chmod 700 /root/.ssh

# Start SSH service when container starts
CMD ["bash", "-c", "service ssh start && exec bash"]


# use this command to build the image
# docker build -t custom-ssh-image .
