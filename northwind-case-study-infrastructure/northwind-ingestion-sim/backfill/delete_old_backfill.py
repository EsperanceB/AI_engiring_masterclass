import boto3

session = boto3.Session(profile_name="northwind")
s3 = session.client("s3")
bucket = "northwind-case-study-ml-ai-engineering"


def delete_before(prefix, cutoff_date):
    paginator = s3.get_paginator("list_objects_v2")
    to_delete = []
    total_scanned = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            total_scanned += 1
            parts = key.split("/")
            date_str = None
            for i in range(len(parts) - 3):
                if len(parts[i]) == 4 and parts[i].isdigit():
                    date_str = f"{parts[i]}-{parts[i+1]}-{parts[i+2]}"
                    break
            if date_str is None or date_str < cutoff_date:
                to_delete.append({"Key": key})
        if total_scanned % 20000 == 0:
            print(f"  ...scanned {total_scanned} so far under {prefix}")
    print(f"{prefix}: scanned {total_scanned}, deleting {len(to_delete)}")
    deleted = 0
    for i in range(0, len(to_delete), 1000):
        batch = to_delete[i : i + 1000]
        s3.delete_objects(Bucket=bucket, Delete={"Objects": batch})
        deleted += len(batch)
        print(f"  deleted {deleted}/{len(to_delete)}")
    return len(to_delete)


for et in ["trial_started", "new_subscription", "seat_added", "cancellation"]:
    delete_before(f"raw/events/{et}/", "2026-07-13")

delete_before("raw/infra_metrics/", "9999-12-31")  # delete ALL (fully backfill-derived)
print("Done.")
