import struct


def packet(tag, body=b""):
    return tag + struct.pack("!I", len(body) + 4) + body
