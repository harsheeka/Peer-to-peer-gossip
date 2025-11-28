import argparse
import asyncio
import datetime
import hashlib
import logging
import random
import sys
from collections import deque

from node import *

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("PeerModule")
logger.setLevel(logging.DEBUG)
critical_handler = logging.StreamHandler()
critical_handler.setLevel(logging.CRITICAL)
logger.addHandler(critical_handler)

def compute_hash(text: str) -> str:
    return hashlib.md5(text.encode()).hexdigest()

class SecureRegistry:
    def __init__(self):
        self._registry = {}

    def __getitem__(self, key: str):
        return self._registry[compute_hash(key)]

    def __setitem__(self, key: str, value):
        self._registry[compute_hash(key)] = value

    def __contains__(self, key: str) -> bool:
        return compute_hash(key) in self._registry

    def get(self, key: str, default=None):
        return self._registry.get(compute_hash(key), default) or []

    def __len__(self):
        return len(self._registry)

class PeerManager:
    def __init__(self, host="localhost", port=0, config="config.txt", out_log=None):
        self.address = (host, port)
        self.config_file = config
        self.out_log = out_log

        self.discovered_seeds = []  # List of all seed nodes extracted from the config file.
        self.discovered_peers = []  # Peers retrieved through seed queries.
        self.peer_nodes = PeerNodeList()  # Collection of peer nodes (from Node module).
        self.seed_nodes = SeedNodeList()  # Collection of seed nodes (from Node module).

        self.outbox = deque()  # Queue for outgoing messages.
        self.gossip_registry = SecureRegistry()  # Keeps track of which peers have received a gossip message.
        self.server_started = asyncio.Event()

        if self.out_log:
            with open(self.out_log, "w") as _:
                pass  # Clear existing log content.

    def log_output(self, message: str):
        if self.out_log:
            with open(self.out_log, 'a') as f:
                f.write(message + "\n")
        print(message)

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        raw = await reader.read(1024) 
        messages = Node.decode_data(raw)
        if not messages:
            writer.close()
            return

        first_msg = messages[0]
        if first_msg.get('message_type') == 'Establish_Peer_Connection':
            logger.info("New connection established from {}:{}".format(first_msg.get('SELF_IP'), first_msg.get('SELF_PORT')))

        # Create a peer instance using message details and the remote socket.
        remote_ip, remote_port = writer.get_extra_info('peername')[:2]
        new_peer = self.peer_nodes.create_node(first_msg.get('SELF_IP'),
                                               first_msg.get('SELF_PORT'),
                                               True,
                                               remote_ip,
                                               remote_port)
        new_peer.reader = reader
        new_peer.writer = writer
        await self.process_peer_messages(new_peer)

    async def process_peer_messages(self, peer):
        while True:
            data = await peer.read()
            if data is None:
                break
            for msg in data:
                await self.interpret_message(peer, msg)
        peer.writer.close()

    async def interpret_message(self, peer, msg: dict):
        msg_type = msg.get('message_type')
        if msg_type == 'Liveness_Request':
            logger.info("Received a Liveness Request")
            self.outbox.append(('Liveness_Reply', peer, msg.get('timestamp')))
        elif msg_type == 'Gossip_Message':
            logger.info("Received a Gossip Message")
            content = msg.get('message_content')
            if content in self.gossip_registry:
                return
            time_stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            self.log_output(f"{time_stamp}: {content}")
            # Maintain a record of peers that received the gossip
            peers_seen = self.gossip_registry.get(content, [])
            peers_seen.append(peer)
            self.gossip_registry[content] = peers_seen
            self.outbox.append(('Gossip_Forward', peer, content))
        elif msg_type == 'Liveness_Reply':
            logger.info("Received a Liveness Reply")
            peer.delayed_liveness_reply = 0

    async def launch_server(self):
        async def client_handler(r, w):
            await self.handle_connection(r, w)

        server = await asyncio.start_server(client_handler, self.address[0], self.address[1])
        self.address = server.sockets[0].getsockname()
        logger.debug(f"Server started at {self.address[0]}:{self.address[1]}")
        self.server_started.set()
        return server

    async def dispatch_messages(self):
        while True:
            while self.outbox:
                item = self.outbox.popleft()
                kind = item[0]
                if kind == "Gossip_Message":
                    content = item[1]
                    self.gossip_registry[content] = list(self.peer_nodes)
                    logger.info("Broadcasting a Gossip Message")
                    await self.peer_nodes.gossip_broadcast(self.address[0], self.address[1], content)
                elif kind == "Liveness_Request":
                    logger.info("Broadcasting a Liveness Request")
                    await self.peer_nodes.liveness_request_broadcast(self.address[0], self.address[1])
                elif kind == "Gossip_Forward":
                    sender, content = item[1], item[2]
                    self.gossip_registry[content] = list(self.peer_nodes)
                    logger.info("Forwarding a Gossip Message")
                    await self.peer_nodes.gossip_forward_broadcast(self.address[0], self.address[1], content, sender)
                elif kind == "Liveness_Reply":
                    target = item[1]
                    await target.send_liveness_reply(self.address[0], self.address[1], item[2])
            await asyncio.sleep(1)
    def parse_seed_config(self):
        seeds = []
        with open(self.config_file, "r") as file:
            for line in file:
                parts = line.strip().split(",")
                if len(parts) < 2:
                    continue
                ip, port_str = parts[0].strip(), parts[1].strip()
                try:
                    port = int(port_str)
                    seeds.append((ip, port))
                except ValueError:
                    continue
        self.discovered_seeds = list(set(seeds))
        return self.discovered_seeds

    async def query_seeds_for_peers(self, seed_subset):
        for seed_addr in seed_subset:
            seed_obj = SeedNode(seed_addr[0], seed_addr[1])
            connection_result = await seed_obj.connect()
            if connection_result is None:
                continue
            self.seed_nodes.append(seed_obj)
            await seed_obj.send_registration_request(self.address[0], self.address[1])
            peers = await seed_obj.send_peer_list_request()
            self.discovered_peers.extend(peers)
        
        if self.seed_nodes:
            self.discovered_peers = list(set(self.discovered_peers) - {self.address})
            self.log_output(f"Peers retrieved from seeds: {self.discovered_peers}")
            return self.discovered_peers
        else:
            self.log_output("No active seed nodes found. Exiting...")
            sys.exit()

    async def connect_to_discovered_peers(self, peers):
        candidate_nodes = []
        for addr in peers:
            try:
                node = PeerNode(addr[0], addr[1], False)
                candidate_nodes.append(node)
                self.peer_nodes.append(node)
            except Exception as ex:
                logger.debug(f"Error initializing peer {addr}: {ex}")
        
        outcomes = await asyncio.gather(*[node.connect_to(self.address[0], self.address[1]) for node in candidate_nodes])
        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        dead_nodes = [candidate_nodes[i] for i, result in enumerate(outcomes) if result is None]
        for dead in dead_nodes:
            self.log_output(f"Inactive Node: {dead.ip}:{dead.port}:{timestamp}:{self.address[0]}:{self.address[1]}")
        
        await asyncio.gather(*[self.seed_nodes.set_peer_dead(node.ip, node.port, timestamp, self.address[0], self.address[1]) for node in dead_nodes])
        
        for dead in dead_nodes:
            self.peer_nodes.remove_peer_node(dead)
        
        await asyncio.gather(*[self.process_peer_messages(node) for node in candidate_nodes if node not in dead_nodes])

    async def generate_periodic_messages(self):
        await asyncio.gather(self.initiate_liveness_checks(), self.initiate_gossip())
    
    async def initiate_gossip(self):
        while len(self.peer_nodes) == 0:
            await asyncio.sleep(2)
        
        for i in range(10):
            base_msg = f"Message-{i}"
            full_message = f"{self.address[0]}:{self.address[1]}:{base_msg}"
            self.outbox.append(("Gossip_Message", full_message))
            await asyncio.sleep(5)

    async def initiate_liveness_checks(self):
        while len(self.peer_nodes) == 0:
            await asyncio.sleep(10)
        
        while True:
            for peer in self.peer_nodes:
                peer.delayed_liveness_reply += 1
            
            logger.info("Sending liveness check requests to peers.")
            self.outbox.append(("Liveness_Request", 0))
            await asyncio.sleep(13)
            
            for peer in list(self.peer_nodes):
                if peer.delayed_liveness_reply > 2:
                    timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    self.log_output(f"Inactive Node: {peer.ip}:{peer.port}:{timestamp}:{self.address[0]}:{self.address[1]}")
                    await self.seed_nodes.set_peer_dead(peer.ip, peer.port, timestamp, self.address[0], self.address[1])
                    self.peer_nodes.remove_peer_node(peer)

    async def run_peer(self):
        logger.debug("Starting peer server...")
        server = await self.launch_server()
        await self.server_started.wait()
        
        self.parse_seed_config()
        required_seeds = (len(self.discovered_seeds) // 2) + 1
        chosen_seeds = random.sample(self.discovered_seeds, required_seeds)
        await self.query_seeds_for_peers(chosen_seeds)
        
        selected_peers = random.sample(self.discovered_peers, min(4, len(self.discovered_peers)))
        logger.info(f"Peer running at {self.address[0]}:{self.address[1]}")
        
        await asyncio.gather(
            server.serve_forever(),
            self.connect_to_discovered_peers(selected_peers),
            self.dispatch_messages(),
            self.generate_periodic_messages()
        )


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("-ip", "--ip", type=str, default="localhost", help="IP address of the peer")
    parser.add_argument("-port", "--port", type=int, default=0, help="Port number for the peer")
    parser.add_argument("-in", "--input", type=str, default="config.txt", help="Configuration file containing seed addresses")
    parser.add_argument("-out", "--out", type=str, help="File to store peer logs")
    args = parser.parse_args()

    out_filename = args.out if args.out else f"output_peer:{args.ip}:{args.port}.txt"
    peer_manager = PeerManager(host=args.ip, port=args.port, config=args.input, out_log=out_filename)
    await peer_manager.run_peer()


if __name__ == "__main__":
    asyncio.run(main())
