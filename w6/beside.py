"""Throwaway: other programs of the computer, holding argv[1] GB that they really use."""
import sys
import time

held = bytearray(b"\x01") * int(float(sys.argv[1]) * 2**30)
print("holding", len(held) >> 20, "MB", flush=True)
while True:
    for at in range(0, len(held), 4096):
        held[at] ^= 1
    time.sleep(10)
