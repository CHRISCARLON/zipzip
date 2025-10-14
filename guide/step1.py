"""
This focuses just reading and outputing the first 100 raw bytes.

Do this so you can see what the raw data being streamed actually looks like.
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

url = "https://opendata.manage-roadworks.service.gov.uk/permit/2020/07.zip"

for chunk in read_first_100_bytes(url):
    print(chunk)
