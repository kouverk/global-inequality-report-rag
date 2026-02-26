# Global Inequality Report RAG Pipeline

A Retrieval-Augmented Generation (RAG) pipeline built on Snowflake Cortex that ingests the World Inequality Report 2026 PDF, parses it into text and image chunks, generates vector embeddings, and enables natural language question-answering grounded in the report's content.

## Architecture

```
PDF Download → Snowflake Stage → AI_PARSE_DOCUMENT → Chunk & Classify → AI_EMBED → Vector Store
                                                                                        ↓
                                                              Question → AI_EMBED → Cosine Similarity → AI_COMPLETE → Answer
```

The pipeline runs entirely within Snowflake using Cortex AI functions — no external LLM APIs or vector databases required.

## Pipeline Steps

### 1. Ingest (`load_pdf_to_snowflake.py`)

- Downloads the World Inequality Report 2026 PDF
- Uploads it to a Snowflake internal stage with server-side encryption
- Tracks ingestion in a metadata table keyed on SHA-256 checksum for idempotency

### 2. Parse & Embed (`parse_and_embed.py`)

- **Parses** the staged PDF using `AI_PARSE_DOCUMENT` in layout mode, extracting structured markdown text and images in a single call
- **Chunks** the text by splitting on paragraph boundaries and classifies each block as `TITLE`, `HEADING`, `PARAGRAPH`, or `FIGURE_CAPTION`
- **Extracts images** from the parsed output, stages them in Snowflake, and deduplicates by image SHA-256
- **Generates embeddings** for all chunks:
  - Text: `AI_EMBED('snowflake-arctic-embed-m-v1.5', ...)` producing 768-dimensional vectors
  - Images: `AI_EMBED('voyage-multimodal-3', TO_FILE(...))` producing 1024-dimensional vectors

### 3. Query (`rag_query.sql`)

- Embeds a natural language question using the same text embedding model
- Retrieves the top 3 most relevant chunks via `VECTOR_COSINE_SIMILARITY`
- Passes those chunks as context to `AI_COMPLETE('mistral-large', ...)` to generate a grounded answer
- Returns the answer alongside source metadata (page numbers, similarity scores, text previews)

## Snowflake Cortex Functions Used

| Function | Purpose |
|---|---|
| `AI_PARSE_DOCUMENT` | Extract structured text and images from the PDF |
| `AI_EMBED` | Generate vector embeddings for text and images |
| `VECTOR_COSINE_SIMILARITY` | Semantic similarity search between question and chunks |
| `AI_COMPLETE` | LLM-powered answer generation (Mistral Large) |
| `TO_FILE` | Reference staged files for Cortex AI functions |

## Setup

### Prerequisites

- Python 3.13+
- A Snowflake account with Cortex AI functions enabled

### Installation

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Configuration

Create a `.env` file with your Snowflake credentials:

```
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
STUDENT_SCHEMA=your_schema
```

### Running the Pipeline

```bash
# Step 1: Download and stage the PDF
python load_pdf_to_snowflake.py

# Step 2: Parse, chunk, and embed
python parse_and_embed.py

# Step 3: Run the RAG query in Snowflake (via Snowsight or any SQL client)
# Open rag_query.sql and execute it, updating the schema variable to match your own
```

Both Python scripts are idempotent — re-running them will skip already-processed files and chunks based on SHA-256 checksums.

## Project Structure

```
.
├── load_pdf_to_snowflake.py   # PDF download and Snowflake stage ingestion
├── parse_and_embed.py         # Document parsing, chunking, and embedding
├── rag_query.sql              # RAG query for natural language Q&A
├── requirements.txt           # Python dependencies
└── data/                      # Local PDF and extracted images (gitignored)
```
