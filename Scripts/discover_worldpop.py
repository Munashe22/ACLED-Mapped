import requests

BASE_API = "https://hub.worldpop.org/rest/data"
resp = requests.get(BASE_API, timeout=30)
resp.raise_for_status()
projects = resp.json().get("data", [])

keywords = ("pop", "age", "sex", "urban", "degurba", "settlement", "bsgm")

print(f"{'Project Alias':<20} | {'Title'}")
print("-" * 80)
for p in projects:
    alias = p.get("alias", "")
    title = p.get("title", "")
    if any(k in alias.lower() or k in title.lower() for k in keywords):
        print(f"{alias:<20} | {title}")
        # Fetch sub-datasets under each matching project alias
        sub_resp = requests.get(f"{BASE_API}/{alias}", timeout=30)
        if sub_resp.status_code == 200:
            for sub in sub_resp.json().get("data", []):
                sub_alias = sub.get("alias", "")
                sub_title = sub.get("title", "")
                print(f"   -> {alias}/{sub_alias:<25} | {sub_title}")