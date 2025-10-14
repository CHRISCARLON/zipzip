"""
This focuses on reading a specific number of raw bytes.

It does this but also returns unused bytes to the buffer so they are there for the next read.
"""

import requests

def read_first_100_bytes(url: str):
    response = requests.get(url, stream=True)
    bytes_read = 0 

    for chunk in response.iter_content(chunk_size=16):
        if chunk:
            bytes_read += len(chunk)
            yield chunk

            if bytes_read >= 300:
                break

def byte_reader(generator):
    buffer = b''

    def read_exact(num_bytes):
        nonlocal buffer
        print(f"\n→ Requesting {num_bytes} bytes")
        print(f"  Buffer already has: {len(buffer)} bytes")

        chunks_fetched = 0
        while len(buffer) < num_bytes:
            chunk = next(generator)
            chunks_fetched += 1
            buffer += chunk
            print(f"  Fetched chunk #{chunks_fetched} ({len(chunk)} bytes), buffer now: {len(buffer)} bytes")

        result = buffer[:num_bytes]
        buffer = buffer[num_bytes:]
        print(f"  Returning {len(result)} bytes, keeping {len(buffer)} unused bytes in buffer")
        return result

    return read_exact

url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"

generator = read_first_100_bytes(url)
read_exact = byte_reader(generator)
sig = read_exact(60)
next_100 = read_exact(100)
next_50 = read_exact(50)
print(sig)
print(next_100)
print(next_50)
