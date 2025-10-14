"""
The code becomes slightly more complex now as we look to decompress data, check cr32 checksums, data descriptors, etc.

We start to see the closure pattern more here.

Each closure returns functions and sets up shared states - such as the buffer where bytes flow in to.
"""

import requests
import struct
import zlib

_DEFAULT_CHUNK_SIZE = 65536


# ============================================================================
# Streaming and buffered reading
# ============================================================================

def stream_url_chunks(url: str, limit_bytes: int = 1242880):
    """Stream data from URL in chunks, up to limit_bytes."""
    response = requests.get(url, stream=True)
    bytes_read = 0

    for chunk in response.iter_content(chunk_size=8192):
        if chunk:
            bytes_read += len(chunk)
            yield chunk

            if bytes_read >= limit_bytes:
                break


def byte_reader(generator):
    """
    Create buffered reader with offset tracking for exact byte reads.

    Returns:
        (_read_exact, _read_until_exhausted): Two functions for reading bytes
    """
    buffer = b''
    offset = 0
    it = iter(generator)

    def _next_chunk():
        """Get next chunk from iterator"""
        return next(it)

    def _read_exact(num_bytes):
        """Read exactly num_bytes, maintaining buffer state"""
        nonlocal buffer, offset

        while len(buffer) - offset < num_bytes:
            chunk = _next_chunk()
            buffer += chunk

        result = buffer[offset:offset + num_bytes]
        offset += num_bytes
        return result

    def _read_until_exhausted(chunk_size=1024):
        """Read chunks until StopIteration, yielding data"""
        nonlocal buffer, offset

        if offset < len(buffer):
            remaining = buffer[offset:]
            offset = len(buffer)
            yield remaining

        try:
            while True:
                chunk = _next_chunk()
                yield chunk
        except StopIteration:
            pass

    return _read_exact, _read_until_exhausted


# ============================================================================
# ZIP header parsing
# ============================================================================

def get_flag_bits(flags):
    """Extract individual flag bits from flags bytes."""
    for byte in flags:
        for i in range(8):
            yield (byte >> i) & 1


def read_zip_local_header(read_exact):
    """
    Read and parse ZIP local file header.

    Returns:
        dict: Header fields including version, compression, sizes, etc.
    """
    # Read and verify signature
    signature = read_exact(4)
    if signature != b'PK\x03\x04':
        raise ValueError(f"Invalid ZIP signature: {signature.hex()}")

    # Read 26-byte header
    header_struct = struct.Struct('<H2sHHHIIIHH')
    header = read_exact(26)
    (version, flags, compression, mod_time, mod_date,
     crc32, compressed_size, uncompressed_size,
     filename_len, extra_len) = header_struct.unpack(header)

    # Parse flags
    flag_bits = tuple(get_flag_bits(flags))

    return {
        'signature': signature,
        'version': version,
        'flags': flags,
        'flag_bits': flag_bits,
        'compression': compression,
        'mod_time': mod_time,
        'mod_date': mod_date,
        'crc32': crc32,
        'compressed_size': compressed_size,
        'uncompressed_size': uncompressed_size,
        'filename_len': filename_len,
        'extra_len': extra_len,
        'has_data_descriptor': flag_bits[3],
    }


def read_filename_and_extra(read_exact, filename_len, extra_len):
    """Read filename and optional extra field."""
    filename = read_exact(filename_len).decode('utf-8')
    extra = read_exact(extra_len) if extra_len > 0 else b''
    return filename, extra


# ============================================================================
# DEFLATE decompression
# ============================================================================

def create_deflate_decompressor():
    """
    Create DEFLATE decompressor.

    Returns:
        (decompress, is_done, num_unused, get_unused_data): Functions to control decompressor
    """
    dobj = zlib.decompressobj(wbits=-zlib.MAX_WBITS)

    def _decompress(compressed_chunk):
        """
        Decompress chunk, handling unconsumed_tail.

        Note: _DEFAULT_CHUNK_SIZE limits how much data decompress() returns at once.
        """
        uncompressed = dobj.decompress(compressed_chunk, _DEFAULT_CHUNK_SIZE)
        if uncompressed:
            yield uncompressed

        while dobj.unconsumed_tail and not dobj.eof:
            uncompressed = dobj.decompress(dobj.unconsumed_tail, _DEFAULT_CHUNK_SIZE)
            if uncompressed:
                yield uncompressed

    def _is_done():
        """Check if decompression is complete."""
        return dobj.eof

    def _num_unused():
        """Get number of unused bytes."""
        return len(dobj.unused_data)

    def _get_unused_data():
        """Get unused data (e.g., data descriptor)."""
        return dobj.unused_data

    return _decompress, _is_done, _num_unused, _get_unused_data


def decompress_deflate_data(compressed_chunks):
    """
    Decompress DEFLATE data and track CRC32/size.

    Returns:
        (data, crc32, size, unused_data): Decompressed results and metadata
    """
    decompress, is_done, num_unused, get_unused_data = create_deflate_decompressor()

    # Decompress all chunks
    decompressed_chunks = []
    for chunk in compressed_chunks:
        if is_done():
            break
        for decompressed in decompress(chunk):
            decompressed_chunks.append(decompressed)

    # Combine and calculate CRC32
    data = b''.join(decompressed_chunks)
    crc32 = zlib.crc32(data)
    size = len(data)
    unused = get_unused_data()

    return data, crc32, size, unused


# ============================================================================
# Data descriptor parsing
# ============================================================================

def parse_data_descriptor(unused_data):
    """
    Parse data descriptor from unused data after decompression.

    Returns:
        dict or None: Descriptor fields (crc32, sizes, descriptor_size) or None if invalid
    """
    if len(unused_data) < 12:
        return None

    # Check for optional signature PK\x07\x08
    has_sig = unused_data[:4] == b'PK\x07\x08'

    if has_sig:
        if len(unused_data) < 16:
            return None
        dd_struct = struct.Struct('<4sIII')
        _, crc32, compressed, uncompressed = dd_struct.unpack(unused_data[:16])
        descriptor_size = 16
    else:
        dd_struct = struct.Struct('<III')
        crc32, compressed, uncompressed = dd_struct.unpack(unused_data[:12])
        descriptor_size = 12

    return {
        'has_signature': has_sig,
        'crc32': crc32,
        'compressed_size': compressed,
        'uncompressed_size': uncompressed,
        'descriptor_size': descriptor_size,
    }


def check_next_signature(unused_data, descriptor_size):
    """
    Check what comes after the data descriptor.

    Returns:
        str or None: 'local_file', 'central_directory', or None
    """
    if len(unused_data) < descriptor_size + 4:
        return None

    next_sig = unused_data[descriptor_size:descriptor_size + 4]

    if next_sig == b'PK\x03\x04':
        return 'local_file'
    elif next_sig == b'PK\x01\x02':
        return 'central_directory'
    else:
        return None


# ============================================================================
# Main processing
# ============================================================================

def process_zip_file(read_exact, read_until_exhausted, verbose=True):
    """
    Process first file in a ZIP archive.

    Args:
        read_exact: Function to read exact number of bytes
        read_until_exhausted: Function to read all remaining bytes
        verbose: Print all the information

    Returns:
        bytes: Decompressed file data
    """
    # Parse header
    header = read_zip_local_header(read_exact)
    filename, extra = read_filename_and_extra(
        read_exact,
        header['filename_len'],
        header['extra_len']
    )

    if verbose:
        print(f"Signature: {header['signature']}")
        print(f"\nHeader Fields:")
        print(f"  Version: {header['version']}")
        print(f"  Flags: {header['flags']}")
        print(f"  Flag Bits: {header['flag_bits']}")
        print(f"  Mod time: {header['mod_time']}")
        print(f"  Mod date: {header['mod_date']}")
        print(f"  CRC32: {header['crc32']}")
        print(f"  Compression: {header['compression']} (0=store, 8=deflate)")
        print(f"  Filename length: {header['filename_len']}")
        print(f"  Extra field length: {header['extra_len']}")
        print(f"  Data descriptor present: {header['has_data_descriptor']}")
        print(f"  Compressed size (header): {header['compressed_size']}")
        print(f"  Uncompressed size (header): {header['uncompressed_size']}")
        print(f"\nFilename: {filename}")
        if extra:
            print(f"Extra field: {extra.hex()}")

    # Read all compressed data
    if verbose:
        print(f"\nReading compressed data...")

    compressed_chunks = []
    bytes_read = 0
    for chunk in read_until_exhausted():
        compressed_chunks.append(chunk)
        bytes_read += len(chunk)
        if verbose:
            print(f"  Read compressed chunk: {len(chunk)} bytes (total: {bytes_read})")

    # Decompress based on compression method
    if header['compression'] == 8:  # DEFLATE
        if verbose:
            print(f"\nDecompressing with DEFLATE...")

        data, crc32, size, unused = decompress_deflate_data(compressed_chunks)

        if verbose:
            print(f"\nDecompression Summary:")
            print(f"  Total decompressed: {size} bytes")
            print(f"  CRC32: {crc32:08x}")
            print(f"  Unused data: {len(unused)} bytes")

        # Verify with data descriptor if present
        if header['has_data_descriptor'] and unused:
            descriptor = parse_data_descriptor(unused)

            if descriptor and verbose:
                print(f"\nData Descriptor (from unused data):")
                print(f"  Raw unused data (first 32 bytes): {unused[:32].hex()}")
                print(f"  Signature: {'Present' if descriptor['has_signature'] else 'Not present'}")
                print(f"  CRC32: {descriptor['crc32']:08x}")
                print(f"  Compressed size: {descriptor['compressed_size']} bytes")
                print(f"  Uncompressed size: {descriptor['uncompressed_size']} bytes")
                print(f"\n  Verification:")
                print(f"    CRC32 match: {descriptor['crc32'] == crc32}")
                print(f"    Uncompressed size match: {descriptor['uncompressed_size'] == size}")

                # Check for next file
                next_type = check_next_signature(unused, descriptor['descriptor_size'])
                if next_type == 'local_file':
                    print(f"\n  Next file detected:")
                    print(f"    Next file signature at byte {descriptor['descriptor_size']}: {unused[descriptor['descriptor_size']:descriptor['descriptor_size']+4].hex()} (local file header)")
                elif next_type == 'central_directory':
                    print(f"\n  End of files detected:")
                    print(f"    Central directory at byte {descriptor['descriptor_size']}: {unused[descriptor['descriptor_size']:descriptor['descriptor_size']+4].hex()}")

        if verbose:
            print(f"\nFull decompressed content:")
            print(data.decode('utf-8', errors='replace'))

        return data

    elif header['compression'] == 0:  # STORED
        if verbose:
            print(f"\nNo compression - data stored as-is")
        data = b''.join(compressed_chunks)
        if verbose:
            print(f"Content: {data.decode('utf-8', errors='replace')}")
        return data

    else:
        raise ValueError(f"Unsupported compression method: {header['compression']}")


# ============================================================================
# Main entry point
# ============================================================================

if __name__ == "__main__":
    url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"

    print(f"Configuration:")
    print(f"  Chunk size for decompression: {_DEFAULT_CHUNK_SIZE} bytes ({_DEFAULT_CHUNK_SIZE // 1024}KB)")
    print(f"  Stream limit: ~1.2MB\n")

    gen = stream_url_chunks(url)
    read_exact, read_until_exhausted = byte_reader(gen)

    process_zip_file(read_exact, read_until_exhausted)
