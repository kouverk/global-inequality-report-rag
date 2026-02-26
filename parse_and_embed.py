import os
import re
import json
import hashlib
import base64
import uuid
from snowflake.snowpark import Session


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


def get_file_sha256(session, schema):
    """Get the SHA-256 of the most recently ingested PDF from the metadata table."""
    result = session.sql(f"""
        SELECT file_sha256 FROM {schema}.ingested_files
        WHERE file_name = 'World_Inequality_Report_2026.pdf'
        ORDER BY ingested_at DESC LIMIT 1
    """).collect()
    if not result:
        raise ValueError("No ingested file found. Run load_pdf_to_snowflake.py first.")
    return result[0][0]


def create_chunks_table(session, schema):
    """Create the chunks table to store text and image chunks with their embeddings."""
    chunks_table = f"{schema}.inequality_doc_chunks_with_embeddings"
    session.sql(f"""
        CREATE TABLE IF NOT EXISTS {chunks_table} (
            chunk_id VARCHAR,
            file_sha256 VARCHAR,
            source_type VARCHAR,
            file_path VARCHAR,
            page_number INTEGER,
            element_index INTEGER,
            chunk_type VARCHAR,
            content VARIANT,
            text_content VARCHAR,
            image_stage_path VARCHAR,
            image_sha256 VARCHAR,
            embedding VECTOR(FLOAT, 768),
            image_embedding VECTOR(FLOAT, 1024),
            parent_chunk_id VARCHAR,
            metadata VARIANT,
            processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
    """).collect()
    print(f"Chunks table ready: {chunks_table}")
    return chunks_table


def chunks_exist_for_checksum(session, chunks_table, file_sha256):
    """Check if chunks already exist for this file checksum."""
    result = session.sql(f"""
        SELECT COUNT(*) FROM {chunks_table}
        WHERE file_sha256 = '{file_sha256}'
    """).collect()
    return result[0][0] > 0


def delete_old_file_version_chunks(session, chunks_table, file_sha256, file_path):
    """Delete chunks from a previous version of the same file (scoped by file_path).

    Only removes rows matching the same file_path but with a different checksum,
    so other documents in the table are never affected.
    """
    result = session.sql(f"""
        DELETE FROM {chunks_table}
        WHERE file_path = '{file_path}' AND file_sha256 != '{file_sha256}'
    """).collect()
    deleted = result[0][0] if result else 0
    if deleted > 0:
        print(f"Deleted {deleted} chunks from previous version of {file_path}")


def classify_block(text):
    """Classify a markdown text block by its structure.

    Returns one of: TITLE, HEADING, FIGURE_CAPTION, IMAGE_REF, PARAGRAPH.
    """
    if re.match(r'^#{1}\s', text):
        return 'TITLE'
    if re.match(r'^#{2,}\s', text):
        return 'HEADING'
    if text.startswith('Figure'):
        return 'FIGURE_CAPTION'
    if text.startswith('!['):
        return 'IMAGE_REF'
    return 'PARAGRAPH'


def parse_document(session, schema):
    """Call AI_PARSE_DOCUMENT once and return the parsed JSON.

    Uses LAYOUT mode with page_split and extract_images enabled.
    Returns the full parsed result for both text and image processing.
    """
    stage = f"@{schema}.world_inequality_reports"
    result = session.sql(f"""
        SELECT AI_PARSE_DOCUMENT(
            TO_FILE('{stage}', 'World_Inequality_Report_2026.pdf'),
            OBJECT_CONSTRUCT('mode', 'LAYOUT', 'page_split', true, 'extract_images', true)
        ) AS parsed_result
    """).collect()
    return json.loads(result[0][0])


def extract_text_chunks(parsed):
    """Extract and classify text blocks from the parsed document JSON.

    Splits each page's markdown content into blocks on double newlines,
    classifies each block by its markdown structure, and assigns
    sequential element indices within each page.

    Returns a list of chunk dicts ready for insertion.
    """
    chunks = []
    for page in parsed['pages']:
        page_number = page['index']
        content = page.get('content', '')
        if not content:
            continue

        blocks = content.split('\n\n')
        element_index = 0
        for block in blocks:
            text = block.strip()
            if len(text) <= 10:
                continue
            chunk_type = classify_block(text)
            if chunk_type == 'IMAGE_REF':
                continue
            element_index += 1
            chunks.append({
                'chunk_id': str(uuid.uuid4()),
                'page_number': page_number,
                'element_index': element_index,
                'chunk_type': chunk_type,
                'text_content': text,
            })
    return chunks


def insert_text_chunks(session, chunks_table, file_sha256, text_chunks):
    """Insert classified text chunks into the chunks table via batch SQL."""
    for chunk in text_chunks:
        text_escaped = chunk['text_content'].replace("'", "''")
        session.sql(f"""
            INSERT INTO {chunks_table} (
                chunk_id, file_sha256, source_type, file_path,
                page_number, element_index, chunk_type, content, text_content,
                embedding, parent_chunk_id, metadata, processed_at
            )
            SELECT
                '{chunk['chunk_id']}',
                '{file_sha256}',
                'PDF',
                'World_Inequality_Report_2026.pdf',
                {chunk['page_number']},
                {chunk['element_index']},
                '{chunk['chunk_type']}',
                OBJECT_CONSTRUCT('text', '{text_escaped}', 'type', '{chunk['chunk_type']}'),
                '{text_escaped}',
                NULL,
                NULL,
                OBJECT_CONSTRUCT('content_length', {len(chunk['text_content'])}, 'chunk_type', '{chunk['chunk_type']}'),
                CURRENT_TIMESTAMP()
        """).collect()
    print(f"Inserted {len(text_chunks)} text chunks (TITLE/HEADING/PARAGRAPH/FIGURE_CAPTION)")


def extract_and_stage_images(session, schema, chunks_table, file_sha256, parsed):
    """Extract images from parsed JSON, stage them, and insert IMAGE chunk rows.

    Reuses the already-parsed document JSON (no second AI_PARSE_DOCUMENT call).
    Computes per-image SHA-256 to skip duplicates.
    """
    stage = f"@{schema}.world_inequality_reports"
    os.makedirs('data/images', exist_ok=True)
    image_count = 0
    skipped = 0

    for page in parsed['pages']:
        page_number = page['index']
        for img_idx, img in enumerate(page.get('images', [])):
            image_id = img['id']
            base64_str = img['image_base64']

            raw_b64 = base64_str.split(',', 1)[1] if ',' in base64_str else base64_str
            image_bytes = base64.b64decode(raw_b64)
            image_sha256 = hashlib.sha256(image_bytes).hexdigest()

            existing = session.sql(f"""
                SELECT COUNT(*) FROM {chunks_table}
                WHERE image_sha256 = '{image_sha256}' AND file_sha256 = '{file_sha256}'
            """).collect()[0][0]

            if existing > 0:
                skipped += 1
                continue

            filename = f"page{page_number}_img{img_idx}.jpg"
            local_path = f"data/images/{filename}"
            with open(local_path, 'wb') as f:
                f.write(image_bytes)
            session.file.put(local_path, f"{stage}/images", auto_compress=False, overwrite=False)

            stage_path = f"images/{filename}"
            session.sql(f"""
                INSERT INTO {chunks_table} (
                    chunk_id, file_sha256, source_type, file_path, page_number, element_index,
                    chunk_type, content, text_content, image_stage_path, image_sha256,
                    embedding, image_embedding, parent_chunk_id, metadata, processed_at
                )
                SELECT
                    UUID_STRING(), '{file_sha256}', 'PDF', 'World_Inequality_Report_2026.pdf',
                    {page_number}, {img_idx + 1}, 'IMAGE',
                    OBJECT_CONSTRUCT('image_id', '{image_id}', 'image_sha256', '{image_sha256}'),
                    NULL, '{stage_path}', '{image_sha256}', NULL, NULL, NULL,
                    OBJECT_CONSTRUCT('image_id', '{image_id}', 'image_sha256', '{image_sha256}'),
                    CURRENT_TIMESTAMP()
            """).collect()
            image_count += 1

    print(f"Extracted and staged {image_count} images ({skipped} skipped as duplicates)")


def embed_chunks(session, schema, chunks_table):
    """Generate embeddings using AI_EMBED for both text and images.

    Text: AI_EMBED('snowflake-arctic-embed-m-v1.5', ...) -> 768-dim vectors
    Images: AI_EMBED('voyage-multimodal-3', TO_FILE(...)) -> 1024-dim vectors
    Only updates rows where the embedding is still NULL.
    """
    stage = f"@{schema}.world_inequality_reports"

    text_sql = f"""
        UPDATE {chunks_table}
        SET embedding = AI_EMBED(
            'snowflake-arctic-embed-m-v1.5',
            text_content
        )
        WHERE embedding IS NULL AND chunk_type != 'IMAGE'
    """
    result = session.sql(text_sql).collect()
    text_updated = result[0][0] if result else 0
    print(f"Generated text embeddings for {text_updated} chunks")

    image_sql = f"""
        UPDATE {chunks_table}
        SET image_embedding = AI_EMBED(
            'voyage-multimodal-3',
            TO_FILE('{stage}', image_stage_path)
        )
        WHERE image_embedding IS NULL AND chunk_type = 'IMAGE'
    """
    result = session.sql(image_sql).collect()
    image_updated = result[0][0] if result else 0
    print(f"Generated image embeddings for {image_updated} chunks")


def process_inequality_doc(session, schema, file_sha256):
    """Parse PDF into structured text and image chunks, then generate embeddings.

    Calls AI_PARSE_DOCUMENT exactly once and reuses the parsed JSON for both
    text chunk extraction and image extraction/staging.
    """
    chunks_table = create_chunks_table(session, schema)
    file_path = 'World_Inequality_Report_2026.pdf'

    if chunks_exist_for_checksum(session, chunks_table, file_sha256):
        count = session.sql(f"SELECT COUNT(*) FROM {chunks_table} WHERE file_sha256 = '{file_sha256}'").collect()[0][0]
        print(f"Chunks already exist for this file version ({count} chunks), skipping parse/insert")
    else:
        delete_old_file_version_chunks(session, chunks_table, file_sha256, file_path)

        print("Calling AI_PARSE_DOCUMENT (single call for text + images)...")
        parsed = parse_document(session, schema)

        text_chunks = extract_text_chunks(parsed)
        print(f"Classified {len(text_chunks)} text blocks from {len(parsed['pages'])} pages")
        insert_text_chunks(session, chunks_table, file_sha256, text_chunks)

        extract_and_stage_images(session, schema, chunks_table, file_sha256, parsed)

    embed_chunks(session, schema, chunks_table)


if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv()

    try:
        schema = os.getenv("STUDENT_SCHEMA")

        print("Connecting to Snowflake...")
        session = connect_to_snowflake()
        print("Connected!")

        file_sha256 = get_file_sha256(session, schema)
        print(f"Processing file with checksum: {file_sha256[:12]}...")

        print("Parsing, chunking, and embedding...")
        process_inequality_doc(session, schema, file_sha256)

        chunks_table = f"{schema}.inequality_doc_chunks_with_embeddings"
        summary = session.sql(f"""
            SELECT chunk_type, COUNT(*) as cnt,
                SUM(CASE WHEN embedding IS NOT NULL THEN 1 ELSE 0 END) as text_embedded,
                SUM(CASE WHEN image_embedding IS NOT NULL THEN 1 ELSE 0 END) as image_embedded
            FROM {chunks_table}
            WHERE file_sha256 = '{file_sha256}'
            GROUP BY chunk_type
            ORDER BY chunk_type
        """).collect()
        print("\nSummary:")
        for row in summary:
            print(f"  {row[0]}: {row[1]} chunks, {row[2]} text embeddings, {row[3]} image embeddings")

        print("\nDone!")
    except Exception as e:
        print(f"Failed at: {e}")
        raise
