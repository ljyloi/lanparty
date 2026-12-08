"""Exercise Linux LANParty adapters using real UDP sockets in two isolated namespaces."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


@contextmanager
def running(args, **kwargs):
    proc = subprocess.Popen(args, **kwargs)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def wait_until(check, description, processes=()):
    deadline = time.monotonic() + 10
    while not check():
        if any(proc.poll() is not None for proc in processes):
            raise RuntimeError(f"process exited while waiting for {description}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out waiting for {description}")
        time.sleep(0.05)


def run(*args):
    return subprocess.check_output(args, text=True)


def receive_game_traffic(destination, port, payload):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("", port))
        if destination == "224.0.2.60":
            membership = socket.inet_aton(destination) + socket.inet_aton("10.10.0.2")
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        sock.settimeout(10)
        print("listening", flush=True)
        received, sender = sock.recvfrom(2048)
        if received != payload or sender[0] != "10.10.0.1":
            raise RuntimeError(f"unexpected datagram: {received!r} from {sender}")
        sock.sendto(b"ack:" + payload, sender)


def send_game_traffic(destination, port, payload):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.settimeout(0.25)
        for _ in range(20):
            sock.sendto(payload, (destination, port))
            try:
                reply, sender = sock.recvfrom(2048)
            except socket.timeout:
                continue
            if reply != b"ack:" + payload or sender != ("10.10.0.2", port):
                raise RuntimeError(f"unexpected reply: {reply!r} from {sender}")
            return
        raise TimeoutError(f"no game reply for {destination}:{port}")


def smoke(server, agent):
    logs = []
    parent_ns = os.readlink("/proc/self/ns/net")
    with tempfile.TemporaryDirectory(prefix="lanparty-smoke-") as temp, ExitStack() as stack:
        tmp = Path(temp)

        def namespace():
            holder = stack.enter_context(running(["unshare", "--net", "--", "sleep", "infinity"]))
            wait_until(
                lambda: os.readlink(f"/proc/{holder.pid}/ns/net") != parent_ns,
                "isolated network namespace",
                (holder,),
            )
            return str(holder.pid), ["nsenter", "--target", str(holder.pid), "--net", "--"]

        def start(prefix, log_name, *args, env=None):
            path = tmp / log_name
            logs.append(path)
            stream = stack.enter_context(path.open("w"))
            proc = stack.enter_context(
                running([*prefix, *args], env=env, stdout=stream, stderr=subprocess.STDOUT)
            )
            return proc, path

        try:
            _, host = namespace()
            guest_pid, guest = namespace()
            # A veth pair carries signaling and encrypted relay packets; game packets use the TUN.
            run(*host, "ip", "link", "add", "host-wire", "type", "veth", "peer", "name", "guest-wire")
            run(*host, "ip", "link", "set", "guest-wire", "netns", guest_pid)
            for ns, iface, addr in [(host, "host-wire", "192.0.2.1"), (guest, "guest-wire", "192.0.2.2")]:
                run(*ns, "ip", "link", "set", "lo", "up")
                run(*ns, "ip", "addr", "add", f"{addr}/24", "dev", iface)
                run(*ns, "ip", "link", "set", iface, "up")

            cert, key = tmp / "cert.pem", tmp / "key.pem"
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                 "-subj", "/CN=192.0.2.1", "-addext", "subjectAltName=IP:192.0.2.1",
                 "-keyout", key, "-out", cert],
                check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            relay, log = start(host, "server.log", server, "-http", "192.0.2.1:8443",
                               "-tls-cert", cert, "-tls-key", key, "-udp", "192.0.2.1:3478")
            wait_until(lambda: "listening on HTTPS" in log.read_text(), "signaling server", (relay,))

            agent_args = [agent, "-server", "wss://192.0.2.1:8443/ws", "-relay-only"]
            agent_env = {**os.environ, "SSL_CERT_FILE": str(cert)}
            run(*host, "ip", "tuntap", "add", "dev", "LANParty", "mode", "tun")
            existing = run(*host, "ip", "-j", "addr", "show", "dev", "LANParty")
            node, log = start(host, "existing-tun.log", *agent_args,
                              "-room", "existing-tun", "-role", "host", env=agent_env)
            if node.wait(timeout=5) == 0 or "unused name" not in log.read_text():
                raise RuntimeError("agent did not reject the existing TUN")
            if run(*host, "ip", "-j", "addr", "show", "dev", "LANParty") != existing:
                raise RuntimeError("agent modified the existing TUN")
            run(*host, "ip", "tuntap", "del", "dev", "LANParty", "mode", "tun")
            print("PASS existing TUN is rejected without changing it")

            multicast = "224.0.2.60/32"
            run(*host, "ip", "route", "add", multicast, "dev", "host-wire", "metric", "1")
            existing = run(*host, "ip", "-j", "route", "show", "exact", multicast)
            node, log = start(host, "route-conflict.log", *agent_args,
                              "-room", "route-conflict", "-role", "host", env=agent_env)
            if node.wait(timeout=5) == 0 or f"add discovery route {multicast}" not in log.read_text():
                raise RuntimeError("agent did not reject the conflicting multicast route")
            if run(*host, "ip", "-j", "route", "show", "exact", multicast) != existing:
                raise RuntimeError("agent changed the existing multicast route")
            if "LANParty" in run(*host, "ip", "-j", "link", "show"):
                raise RuntimeError("TUN persisted after the route setup failed")
            run(*host, "ip", "route", "del", multicast, "dev", "host-wire", "metric", "1")
            print("PASS a route conflict leaves the existing route intact and removes the new TUN")

            overlapping_routes = [
                ("main", "10.10.0.0/24"),
                ("main", "10.10.0.64/26"),
                ("main", "10.0.0.0/8"),
                ("100", "10.10.0.42/32"),
            ]
            for idx, (table, prefix) in enumerate(overlapping_routes):
                run(*host, "ip", "route", "add", prefix, "dev", "host-wire", "table", table)
                route_show = ["ip", "-j", "route", "show", "table", table, "exact", prefix]
                existing = run(*host, *route_show)
                node, log = start(host, f"subnet-conflict-{idx}.log", *agent_args,
                                  "-room", f"subnet-conflict-{idx}", "-role", "host", env=agent_env)
                wait_until(lambda: node.poll() is not None or "[agent] ready" in log.read_text(),
                           "route conflict result")
                if node.poll() in (None, 0) or f"overlaps existing route {prefix}" not in log.read_text():
                    raise RuntimeError(f"agent did not reject overlapping route {prefix}")
                if run(*host, *route_show) != existing:
                    raise RuntimeError(f"agent changed overlapping route {prefix}")
                if "LANParty" in run(*host, "ip", "-j", "link", "show"):
                    raise RuntimeError("TUN persisted after subnet route conflict")
                run(*host, "ip", "route", "del", prefix, "dev", "host-wire", "table", table)
            print("PASS overlapping LAN subnets are rejected without changing existing routes")

            # Model OpenVPN's redirect-gateway def1 alongside the ordinary default gateway.
            run(*host, "ip", "route", "add", "default", "via", "192.0.2.2")
            split_defaults = ["0.0.0.0/1", "128.0.0.0/1"]
            for prefix in split_defaults:
                run(*host, "ip", "route", "add", prefix, "via", "192.0.2.2")
            original_defaults = {
                prefix: run(*host, "ip", "-j", "route", "show", "exact", prefix)
                for prefix in split_defaults
            }

            nodes = []
            for ns, role, ip in [(host, "host", "10.10.0.1"), (guest, "guest", "10.10.0.2")]:
                node, log = start(ns, f"{role}.log", *agent_args,
                                  "-room", "linux-smoke", "-role", role, env=agent_env)
                wait_until(lambda: "[agent] ready" in log.read_text(), f"{role} agent", (node,))
                link, = json.loads(run(*ns, "ip", "-j", "-4", "address", "show", "dev", "LANParty"))
                addresses = {(addr["local"], addr["prefixlen"]) for addr in link["addr_info"]}
                if (ip, 24) not in addresses or link["mtu"] != 1280 or "UP" not in link["flags"]:
                    raise RuntimeError(f"{role} TUN has unexpected address, MTU or flags: {link}")
                nodes.append((ns, node))

            load_script = f"import runpy; globals().update(runpy.run_path({str(Path(__file__).resolve())!r})); "
            for destination, port, payload in [
                ("255.255.255.255", 62900, b"CIV6_ROOM:LANParty:62900"),
                ("224.0.2.60", 4445, b"[MOTD]LANParty[/MOTD][AD]25565[/AD]"),
                ("10.10.0.2", 62901, b"LANParty-game-sync"),
            ]:
                sender_code = f"send_game_traffic({destination!r}, {port}, {payload!r})"
                receiver_code = f"receive_game_traffic({destination!r}, {port}, {payload!r})"
                recv, log = start(guest, f"recv-{port}.log", sys.executable, "-c", load_script + receiver_code)
                wait_until(lambda: "listening" in log.read_text(), "guest UDP socket", (recv,))
                run(*host, sys.executable, "-c", load_script + sender_code)
                if recv.wait(timeout=5) != 0:
                    raise RuntimeError(f"guest receiver failed for {destination}:{port}")
                print(f"PASS {destination}:{port} discovery/game payload and unicast reply")

            for ns, node in reversed(nodes):
                node.terminate()
                if node.wait(timeout=5) != 0:
                    raise RuntimeError("agent failed to shut down cleanly")
                if "LANParty" in run(*ns, "ip", "-j", "link", "show"):
                    raise RuntimeError("TUN persisted after agent exit")
                for dst in ("255.255.255.255/32", "224.0.2.60/32"):
                    if json.loads(run(*ns, "ip", "-j", "route", "show", "exact", dst)):
                        raise RuntimeError(f"discovery route {dst} persisted after agent exit")
            print("PASS TUN interfaces and discovery routes removed on exit")
            for prefix, original in original_defaults.items():
                if run(*host, "ip", "-j", "route", "show", "exact", prefix) != original:
                    raise RuntimeError(f"agent changed split default route {prefix}")
            print("PASS game traffic works with split default routes, which are preserved")
        except Exception:
            for log in logs:
                print(f"--- {log.name} ---\n{log.read_text()}", file=sys.stderr)
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("server", type=lambda path: Path(path).resolve(strict=True))
    parser.add_argument("agent", type=lambda path: Path(path).resolve(strict=True))
    args = parser.parse_args()
    smoke(args.server, args.agent)
