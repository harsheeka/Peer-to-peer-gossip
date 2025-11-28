import argparse
import asyncio
import json
import logging
import socket

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger("SeedModule")
logger.setLevel(logging.DEBUG)
crit_handler = logging.StreamHandler()
crit_handler.setLevel(logging.CRITICAL)
logger.addHandler(crit_handler)


class SeedServer:
    ENCODING = 'utf-8'
    BUFFER_SIZE = 8192

    def __init__(self, host="localhost", port=0, log_file=None):
        self.address = (host, port)
        self.active_peers = []  # List of registered peer addresses.
        self.log_file = log_file
        if self.log_file:
            with open(self.log_file, "w") as _:
                pass

    def write_log(self, text: str):
        if self.log_file:
            with open(self.log_file, "a") as f:
                f.write(text + "\n")
        print(text)

    @staticmethod
    def fetch_local_ip():
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))
            ip_addr = s.getsockname()[0]
        except Exception:
            ip_addr = "127.0.0.1"
        finally:
            s.close()
        return ip_addr

    @classmethod
    def pack_message(cls, data: dict) -> bytes:
        return (json.dumps(data) + '\0').encode(cls.ENCODING)

    @classmethod
    def unpack_message(cls, data: bytes):
        try:
            parts = data.decode(cls.ENCODING).strip('\0').split('\0')
            return [json.loads(chunk) for chunk in parts if chunk]
        except Exception as e:
            logger.info(f"Error unpacking message: {e}")
            return []

    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        while True:
            raw_data = await reader.read(self.BUFFER_SIZE)
            if not raw_data:
                break
            messages = self.unpack_message(raw_data)
            for msg in messages:
                if not msg:
                    continue
                msg_type = msg.get('message_type')
                if msg_type == 'Registration_Request':
                    peer_addr = (msg.get('SELF_IP'), msg.get('SELF_PORT'))
                    logger.info(f"Registration received from {peer_addr[0]}:{peer_addr[1]}")
                    self.write_log(f"Registration Request:{peer_addr[0]}:{peer_addr[1]}")
                    if peer_addr not in self.active_peers:
                        self.active_peers.append(peer_addr)
                elif msg_type == 'Peer_List_Request':
                    logger.debug("Peer list requested by a client.")
                    reply = {
                        'message_type': 'Peer_List_Response',
                        'content': self.active_peers
                    }
                    writer.write(self.pack_message(reply))
                    await writer.drain()
                elif msg_type == 'Dead_Peer_Info':
                    dead_addr = (msg.get('DEAD_IP'), msg.get('DEAD_PORT'))
                    ts = msg.get('timestamp')
                    self.write_log(f"Dead Node:{msg.get('DEAD_IP')}:{msg.get('DEAD_PORT')}:{ts}:{msg.get('SELF_IP')}:{msg.get('SELF_PORT')}")
                    while dead_addr in self.active_peers:
                        self.active_peers.remove(dead_addr)
        writer.close()

    async def run_seed_server(self):
        server = await asyncio.start_server(self.handle_client, self.address[0], self.address[1])
        self.address = server.sockets[0].getsockname()
        logger.info(f"Seed server bound at {self.address[0]}:{self.address[1]}")
        await server.serve_forever()


def parse_arguments():
    parser = argparse.ArgumentParser()
    parser.add_argument("-ip", "--ip", type=str, default="localhost", help="IP address for the seed")
    parser.add_argument("-port", "--port", type=int, default=0, help="Port number for the seed")
    parser.add_argument("-out", "--out", type=str, help="Output file for seed logs")
    return parser.parse_args()


async def main(args):
    log_filename = args.out if args.out else f"output_seed:{args.ip}:{args.port}"
    seed_instance = SeedServer(host=args.ip, port=args.port, log_file=log_filename)
    await seed_instance.run_seed_server()


if __name__ == "__main__":
    args = parse_arguments()
    asyncio.run(main(args))
