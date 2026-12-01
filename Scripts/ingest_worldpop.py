import os
from urllib.parse import urlparse
import boto3
from boto3.s3.transfer import TransferConfig
import requests

# ================= CONFIGURATION =================
S3_BUCKET = "dsan-6000-jenimu-final-bucket"
S3_PREFIX = "worldpop"

ISO3_CODES = ["MMR"]
YEARS = [2020, 2021, 2022, 2023, 2024, 2025]

# Run once with True to verify exact filenames & counts before uploading!
DRY_RUN = False

DATASETS = {
    "pop_counts": "https://hub.worldpop.org/rest/data/pop/G2_CN_POP_R25A_100m",
    "age_sex": "https://hub.worldpop.org/rest/data/age_structures/G2_CN_Age_R25A_100m",
    "age_u18": "https://hub.worldpop.org/rest/data/age_structures/G2_Age_U18_R25A_100m",
    "degree_urbanisation": "https://hub.worldpop.org/rest/data/dug/dug_g2_v1",
    "urban_change": "https://hub.worldpop.org/rest/data/urban_change/ucic",
}

FILTER_AGE_SEX = True
# Includes both _0_ and _00_ patterns to catch Global 1 & Global 2 naming conventions
KEEP_AGE_TAGS = ("_0_", "_00_", "_1_", "_01_", "_65_", "_70_", "_75_", "_80_")
# =================================================

s3 = boto3.client("s3")
transfer_config = TransferConfig(multipart_chunksize=16 * 1024 * 1024)


def object_exists(bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except s3.exceptions.ClientError:
        return False


def parse_year(raw_year) -> int | None:
    try:
        return int(raw_year)
    except (TypeError, ValueError):
        return None


def stream_to_s3(url: str, bucket: str, key: str):
    if object_exists(bucket, key):
        print(f"  [SKIP] Already in S3: s3://{bucket}/{key}")
        return

    if DRY_RUN:
        print(f"  [DRY-RUN] Would upload: {os.path.basename(url)} -> s3://{bucket}/{key}")
        return

    print(f"  [UPLOAD] {url} -> s3://{bucket}/{key}")
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        r.raw.decode_content = True
        s3.upload_fileobj(
            Fileobj=r.raw,
            Bucket=bucket,
            Key=key,
            ExtraArgs={"ContentType": "image/tiff"},
            Config=transfer_config,
        )


def main():
    total_matched = 0
    for category, endpoint in DATASETS.items():
        print(f"\n=== Category: {category} ({endpoint}) ===")
        for iso3 in ISO3_CODES:
            resp = requests.get(f"{endpoint}?iso3={iso3}", timeout=30)
            if resp.status_code != 200:
                print(f"  [WARN] HTTP {resp.status_code} for {iso3} at {endpoint}")
                continue

            entries = resp.json().get("data", [])
            if not entries:
                print(f"  [WARN] No records returned for {iso3} at {endpoint}")
                continue

            for entry in entries:
                raw_year = entry.get("popyear")
                year = parse_year(raw_year)

                # If a dataset has an integer year, filter by YEARS;
                # if popyear is non-numeric/spanning (e.g., "2000-2020"), keep and label cleanly
                if year is not None:
                    if year not in YEARS:
                        continue
                    year_partition = f"year={year}"
                else:
                    year_partition = f"year={raw_year or 'unspecified'}"

                for file_url in entry.get("files", []):
                    if not file_url.lower().endswith(".tif"):
                        continue

                    filename = os.path.basename(urlparse(file_url).path)

                    if category == "age_sex" and FILTER_AGE_SEX:
                        if not any(tag in filename for tag in KEEP_AGE_TAGS):
                            continue

                    s3_key = f"{S3_PREFIX}/{category}/iso3={iso3}/{year_partition}/{filename}"
                    total_matched += 1
                    try:
                        stream_to_s3(file_url, S3_BUCKET, s3_key)
                    except Exception as err:
                        print(f"  [ERROR] Failed {file_url}: {err}")

    print(f"\nFinished! Total GeoTIFFs matched: {total_matched} (DRY_RUN={DRY_RUN})")


if __name__ == "__main__":
    main()