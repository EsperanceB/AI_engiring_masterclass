"""Download Kaggle datasets and upload them to S3 under a /raw prefix.

Requires:
  - ~/.kaggle/kaggle.json (Kaggle API token)
  - AWS credentials configured (aws configure / env vars)
"""
import pathlib
import tempfile

import boto3
from kaggle.api.kaggle_api_extended import KaggleApi

BUCKET = "northwind-case-study-ml-ai-engineering"
S3_PREFIX = "raw"
AWS_PROFILE = "northwind"

DATASETS = [
    "nnthanh101/aws-saas-sales",
    "rivalytics/saas-subscription-and-churn-analytics-dataset",
    "suhanigupta04/saas-customer-churn-prediction-dataset",
    "ziya07/strategic-supply-chain-demand-forecasting-dataset",
]


def main():
    api = KaggleApi()
    api.authenticate()

    session = boto3.Session(profile_name=AWS_PROFILE)
    s3 = session.client("s3")

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_root = pathlib.Path(tmpdir)

        for slug in DATASETS:
            dataset_name = slug.split("/")[1]
            dest_dir = tmp_root / dataset_name
            dest_dir.mkdir(parents=True, exist_ok=True)

            print(f"Downloading {slug} ...")
            api.dataset_download_files(slug, path=str(dest_dir), unzip=True, quiet=False)

            for file_path in dest_dir.rglob("*"):
                if file_path.is_file():
                    relative_path = file_path.relative_to(dest_dir)
                    s3_key = f"{S3_PREFIX}/{dataset_name}/{relative_path.as_posix()}"
                    print(f"Uploading {file_path.name} -> s3://{BUCKET}/{s3_key}")
                    s3.upload_file(str(file_path), BUCKET, s3_key)

    print("Done.")


if __name__ == "__main__":
    main()
