"""Sent with the start command so it also works with pre-batch daemons."""

import socket
import time


def wait_ready(socket_path: str, p, timeout: float = 3.0) -> bool:
    """A socket can outlive a crashed daemon and a failed replacement."""
    deadline = time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                sock.settimeout(remaining)
                sock.connect(socket_path)
                sock.sendall(p.encode(p.simple_request(0, p.OP_HEALTH)))
                with sock.makefile("rb") as reply:
                    frame = p.decode(reply.readline())
            data = frame.get("data")
            return (
                frame.get("type") == p.TYPE_RESULT
                and frame.get("id") == 0
                and isinstance(data, dict)
                and data.get("ok") is True
            )
        except (OSError, ValueError):
            time.sleep(min(0.1, remaining))
    return False
