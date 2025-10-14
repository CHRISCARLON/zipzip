import requests
from zipzip import zipzip

url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"

print(f"Streaming ZIP file from: {url}\n")

response = requests.get(url, stream=True)
response.raise_for_status()

def uncompressed_data():
    for chunk in response.iter_content(chunk_size=8192):
        if chunk:
            yield chunk

for file_name, file_size, unzipped_chunks in zipzip(uncompressed_data()):
    print(f"File: {file_name.decode('utf-8')}")
    print(f"Size: {file_size if file_size is not None else 'Unknown'} bytes")

    bytes_read = 0
    preview_shown = False
    for chunk in unzipped_chunks:
        if not preview_shown and bytes_read < 100:
            preview_bytes = chunk[:min(100 - bytes_read, len(chunk))]
            if preview_bytes:
                print(f"Preview: {preview_bytes}")
                preview_shown = True
        bytes_read += len(chunk)

    print(f"Total bytes read: {bytes_read}")
    print("-" * 80)
    print()

print("Done!")
