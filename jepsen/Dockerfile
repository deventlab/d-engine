# Use the JDK 21 base image (official ARM64 image)
FROM eclipse-temurin:21-jdk-jammy

# Install Leiningen
RUN apt-get update && \
    apt-get install -y \
    curl \
    git \
    gcc \
    build-essential \
    openssh-server \
    telnet \
    procps \
    net-tools \
    lsof \
    gnuplot \
    graphviz \
    vim && \
    curl -L https://raw.githubusercontent.com/technomancy/leiningen/stable/bin/lein > /usr/local/bin/lein && \
    chmod +x /usr/local/bin/lein && \
    lein self-install && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Configure SSH Environment
COPY sshkeys /root/.ssh
RUN chmod 600 /root/.ssh/id_rsa && \
    mkdir /var/run/sshd && \
    echo 'root:root' | chpasswd && \
    sed -i 's/#PermitRootLogin prohibit-password/PermitRootLogin yes/' /etc/ssh/sshd_config

# Set the time zone (Asia/Shanghai)
RUN ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime && \
    echo "Asia/Shanghai" > /etc/timezone

# Copy project files
WORKDIR /app
COPY java-src java-src
COPY src src
COPY project.clj project.clj

# Install Clojure dependencies and compile Java stubs
RUN lein deps && lein javac

EXPOSE 22
CMD ["/bin/sh", "-c", "/usr/sbin/sshd -D && eval $(ssh-agent -s) && ssh-add /root/.ssh/id_rsa"]
