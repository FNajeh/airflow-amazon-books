import requests; r = requests.get("https://openlibrary.org/search.json?q=data+engineering&limit=5"); print(r.status_code); print(r.text[:500])
