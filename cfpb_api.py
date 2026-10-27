import requests

BASE_URL = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"

params = {
    "date_received_min": "2026-10-01",
    "date_received_max": "2026-10-08",
    "size": 10,
    "sort": "created_date_desc",
    "no_aggs": "true"
}

response = requests.get(
    BASE_URL,
    params=params,
    headers={"Accept": "application/json"},
    timeout=60
)

response.raise_for_status()

data = response.json()

print("HTTP status:", response.status_code)
print("Complaints matching filter:", data["hits"]["total"]["value"])