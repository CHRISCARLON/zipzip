"""
Here what we'll do is try and identify the file signature (or Magic Number)
of a zip file.

Compare the zip file output vs the geopackage output.
"""

import requests

def read_first_100_bytes(url: str):
    response = requests.get(url, stream=True)
    bytes_read = 0 

    for chunk in response.iter_content(chunk_size=16):
        if chunk:
            bytes_read += len(chunk)
            yield chunk

            if bytes_read >= 100:
                break

def find_signature(chunk_generator):
    first_chunk = next(chunk_generator)
    signature = first_chunk[:4]

    match signature:
            case b'PK\x03\x04':
                print(first_chunk)
                print(signature)
                return True
            case _: 
                print("Not a ZIP file!")
                print(first_chunk)
                print(f"  Found: {signature}")
                return False

url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"
url_geo_pack = "https://data.london.gov.uk/download/3709a928-c39f-464d-8135-206ce50e9f85/7ead9d2c-24fb-40b0-b535-60764b2d0fbd/Flood_Risk.gpkg"

generator = read_first_100_bytes(url)
sig = find_signature(generator)
print(sig)

generator = read_first_100_bytes(url_geo_pack)
sig = find_signature(generator)
print(sig)
