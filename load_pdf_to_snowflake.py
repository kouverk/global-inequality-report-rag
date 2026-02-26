import os
import hashlib
from snowflake.snowpark import Session
import requests


def connect_to_snowflake():
    """Create and return a Snowpark session using credentials from environment variables."""
    session = Session.builder.configs({
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "password": os.getenv("SNOWFLAKE_PASSWORD"),
        "role": "all_users_role",
        "warehouse": "COMPUTE_WH",
        "database": "dataexpert_student",
        "schema": os.getenv("STUDENT_SCHEMA"),
    }).create()
    return session


def compute_file_sha256(file_path):
    """Compute SHA-256 hash of a local file."""
    sha256 = hashlib.sha256()
    with open(file_path, 'rb') as f:
        for chunk in iter(lambda: f.read(8192), b''):
            sha256.update(chunk)
    return sha256.hexdigest()


def create_stage(session, schema):
    """Create the stage with server-side encryption if it doesn't already exist."""
    session.sql(f"""
        CREATE STAGE IF NOT EXISTS {schema}.world_inequality_reports
        ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
    """).collect()


def create_ingestion_metadata_table(session, schema):
    """Create table to track which files have been ingested and their checksums."""
    session.sql(f"""
        CREATE TABLE IF NOT EXISTS {schema}.ingested_files (
            file_name VARCHAR,
            file_sha256 VARCHAR,
            staged_path VARCHAR,
            ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
            PRIMARY KEY (file_sha256)
        )
    """).collect()


def pull_down_pdf():
    """Download the World Inequality Report PDF if it doesn't already exist locally."""
    save_path = 'data/World_Inequality_Report_2026.pdf'
    if os.path.exists(save_path):
        print(f"PDF already exists at {save_path}, skipping download")
        return save_path
    url = "https://wir2026.wid.world/www-site/uploads/2026/01/World_Inequality_Report_2026.pdf"
    os.makedirs('data', exist_ok=True)
    response = requests.get(url)
    response.raise_for_status()
    with open(save_path, 'wb') as f:
        f.write(response.content)
    print(f"PDF successfully downloaded and saved to: {save_path}")
    return save_path


def load_file_to_snowflake(session, schema, local_path):
    """Upload PDF to stage only if this exact file (by checksum) hasn't been ingested before."""
    file_sha256 = compute_file_sha256(local_path)
    file_name = os.path.basename(local_path)
    stage_path = f"@{schema}.world_inequality_reports"

    # Check if this exact file has already been ingested
    existing = session.sql(f"""
        SELECT file_sha256 FROM {schema}.ingested_files
        WHERE file_sha256 = '{file_sha256}'
    """).collect()

    if existing:
        print(f"File {file_name} (sha256: {file_sha256[:12]}...) already ingested, skipping upload")
        return file_sha256

    # Upload to stage
    session.file.put(local_path, stage_path, auto_compress=False, overwrite=True)

    # Record ingestion
    session.sql(f"""
        INSERT INTO {schema}.ingested_files (file_name, file_sha256, staged_path)
        VALUES ('{file_name}', '{file_sha256}', '{stage_path}/{file_name}')
    """).collect()

    print(f"Uploaded {file_name} (sha256: {file_sha256[:12]}...) to stage")
    return file_sha256


if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()

    try:
        schema = os.getenv("STUDENT_SCHEMA")

        # Step 1: Download PDF locally
        print("Step 1: Downloading PDF...")
        local_path = pull_down_pdf()

        # Step 2: Connect to Snowflake
        print("Step 2: Connecting to Snowflake...")
        session = connect_to_snowflake()
        print("Connected!")

        # Step 3: Create stage and metadata table
        print("Step 3: Setting up stage and metadata...")
        create_stage(session, schema)
        create_ingestion_metadata_table(session, schema)

        # Step 4: Upload PDF (skips if checksum already exists)
        print("Step 4: Uploading PDF to stage...")
        file_sha256 = load_file_to_snowflake(session, schema, local_path)
        print(f"File checksum: {file_sha256[:12]}...")

        print("Done!")
    except Exception as e:
        print(f"Failed at: {e}")
        raise
