def get_flag_bits(flags):
    for byte in flags:
        print(f"Processing byte: {byte} (binary: {bin(byte)})")
        for i in range(8):
            result = (byte >> i) & 1
            print(result)
            yield result

var = b'\x08\x00'
print("Input:", var)
print("\nCalling get_flag_bits...\n")

result_tuple = tuple(get_flag_bits(var))

print("\n" + "="*50)
print(f"Final tuple: {result_tuple}")
print(f"flag_bits[3] = {result_tuple[3]}")
