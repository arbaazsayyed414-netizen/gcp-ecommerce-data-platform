import io
import sys
import requests

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

sys.path.insert(
    0,
    str(PROJECT_ROOT / "src")
)

from ingestion_api.ingest import extract_data


def main():

    output = io.BytesIO()

    with requests.Session() as session:

        result = extract_data(
            session=session,
            entity="orders",
            token="dummy-test-token",
            output_file=output
        )

    print("\nExtraction metrics:")
    print(result)


if __name__ == "__main__":

    main()
