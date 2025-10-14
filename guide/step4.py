"""
Now we can stream bytes and read exact amount of bytes whilst returning the excess back to the buffer...

We can no start to work with the bytes in a more structured way.

We'll look at the header and build out what is packed into that.
"""

import requests
import struct

def read_first_100_bytes(url: str):
    response = requests.get(url, stream=True)
    bytes_read = 0 

    for chunk in response.iter_content(chunk_size=16):
        if chunk:
            bytes_read += len(chunk)
            yield chunk

            if bytes_read >= 100:
                break

def byte_reader(generator):
    buffer = b''

    def read_exact(num_bytes):
        nonlocal buffer
        while len (buffer) < num_bytes:
          chunk = next(generator)
          buffer += chunk
        result = buffer[:num_bytes]
        buffer = buffer[num_bytes:]
        return result
    
    return read_exact
          

url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"

# Create the header parser
# Format: '<H2sHHHIIIHH'
# < = little-endian
# H = unsigned short (2 bytes)
# I = unsigned int (4 bytes)
# 2s = 2 raw bytes
header_struct = struct.Struct('<H2sHHHIIIHH')

gen2 = read_first_100_bytes(url)
read_exact = byte_reader(gen2)

signature = read_exact(4)
print(f"Signature: {signature}")

header = read_exact(26)
print(f"Header: {header}")

parsed = header_struct.unpack(header)

(version, flags, compression, mod_time, mod_date,
crc32, compressed_size, uncompressed_size,
filename_len, extra_len) = parsed

print(f"Header Fields:")
print(f"  Version: {version}")
print(f"  Compression: {compression}")
print(f"  Filename length: {filename_len}")
print(f"  Compressed Size: {compressed_size}")

filename_bytes = read_exact(filename_len)
filename = filename_bytes.decode('utf-8')
print(f"Filename: {filename}")

if extra_len > 0:
    extra = read_exact(extra_len)
    print(f"\n➕ Extra field: {extra.hex()}")

print(f"\nCompressed Data:")

compressed_data = b''
try:
    for i in range(10): 
        chunk = read_exact(10)
        compressed_data += chunk
        print(f"  Chunk {i+1}: {chunk}")
except StopIteration:
    print(f"  (No more data)")