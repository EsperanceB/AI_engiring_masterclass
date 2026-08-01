"""Standalone prediction helper run under a Python 3.11 / scikit-learn==1.2.1
venv (.venv-sklearn-eval) that exactly matches the SageMaker SKLearn training
container's framework_version (1.2-1). Needed because the main orchestration
environment's scikit-learn (1.9.0) can't safely unpickle a Tree built by
1.2.1 - the internal Cython node-array dtype changed between versions and
raises ValueError on load. Invoked as a subprocess from compare_results.py
so the version-sensitive unpickling happens in an environment where it's
actually safe.

Usage: predict_sklearn_compat.py <model_dir> <test_csv_no_header> <out_path>
Test CSV's first column is the target (dropped); remaining columns are
features, matching the exact column order model.joblib was trained on.
"""

import sys

import joblib
import pandas as pd


def main():
    model_dir, test_csv, out_path = sys.argv[1], sys.argv[2], sys.argv[3]
    model = joblib.load(f"{model_dir}/model.joblib")
    test_df = pd.read_csv(test_csv, header=None)
    X_test = test_df.iloc[:, 1:].values
    predictions = model.predict(X_test)
    with open(out_path, "w") as f:
        for value in predictions:
            f.write(f"{value}\n")


if __name__ == "__main__":
    main()
