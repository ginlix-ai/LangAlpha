# The Linux environment a Windows PC runs the helper in. One for every product:
# what it is called there is the server's (ssh_pairing/windows_helper.py).
FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09

# tzdata: WSL sets the clock's zone from Windows' by it.
RUN apt-get update -q \
 && DEBIAN_FRONTEND=noninteractive apt-get install -yq --no-install-recommends \
      systemd systemd-sysv dbus-user-session libpam-systemd sudo tzdata \
      ca-certificates curl git openssh-client openssh-sftp-server \
      bash-completion fuse3 iproute2 less procps unzip xz-utils \
 && rm -rf /var/lib/apt/lists/* /var/log/* /var/cache/debconf/*-old

# What the agent's browser loads and draws with. The person downloads the browser
# itself from the app, and that brings no libraries. Nothing here drives Windows' own.
RUN apt-get update -q \
 && DEBIAN_FRONTEND=noninteractive apt-get install -yq --no-install-recommends \
      libasound2t64 libatk-bridge2.0-0t64 libatk1.0-0t64 libatspi2.0-0t64 libcairo2 \
      libcups2t64 libdbus-1-3 libdrm2 libgbm1 libglib2.0-0t64 libnspr4 libnss3 \
      libpango-1.0-0 libx11-6 libxcb1 libxcomposite1 libxdamage1 libxext6 libxfixes3 \
      libxkbcommon0 libxrandr2 xvfb \
      fonts-liberation fonts-noto-color-emoji fonts-wqy-zenhei \
 && rm -rf /var/lib/apt/lists/* /var/log/* /var/cache/debconf/*-old

# For `la`, and for what the agent runs with npx.
ARG NODE=v24.24.0
RUN case "$(uname -m)" in \
      x86_64) arch=x64 sha=e18f625c59096773a08eabc889e41a9b44a265478ca3ad36441b66f8216dde17 ;; \
      aarch64) arch=arm64 sha=1d72b6c0f94bed300f455af7a57c373b1b899cf6768c51176b336a200db5de31 ;; \
    esac \
 && curl -fsSL --retry 3 -o /tmp/node.txz "https://nodejs.org/dist/$NODE/node-$NODE-linux-$arch.tar.xz" \
 && echo "$sha  /tmp/node.txz" | sha256sum -c \
 && tar -xJf /tmp/node.txz -C /usr/local --strip-components=1 \
      --exclude='*/include' --exclude='*/share' --exclude='*/CHANGELOG.md' --exclude='*/README.md' \
 && rm /tmp/node.txz

# One account with no password that may install what it needs. Its services run
# with nobody signed in, and it finds Windows' own programs from them too: WSL
# puts those on PATH only in a terminal.
RUN userdel -r ubuntu 2>/dev/null; useradd -m -u 1000 -s /bin/bash agent \
 && echo 'agent ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/agent && chmod 440 /etc/sudoers.d/agent \
 && mkdir -p /var/lib/systemd/linger && touch /var/lib/systemd/linger/agent \
 && install -d -o agent -g agent /home/agent/langalpha
COPY windows-path.sh /etc/profile.d/
COPY wsl.conf /etc/wsl.conf
COPY stay-open /usr/local/bin/
# Both units the helper comes with: the installer's and the APT package's.
COPY own-session.conf /etc/systemd/user/langalpha-helper-.service.d/
COPY own-session.conf /etc/systemd/user/langalpha-helper@.service.d/

# What WSL does itself, and these would undo.
RUN systemctl mask systemd-resolved.service systemd-networkd.service \
      systemd-tmpfiles-setup.service systemd-tmpfiles-clean.service systemd-tmpfiles-clean.timer \
      systemd-tmpfiles-setup-dev-early.service systemd-tmpfiles-setup-dev.service tmp.mount \
 && truncate -s 0 /etc/machine-id
