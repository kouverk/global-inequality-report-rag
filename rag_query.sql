-- RAG (Retrieval-Augmented Generation) query using Snowflake Cortex
-- 1. Embeds a question into a vector
-- 2. Finds the top 3 most relevant chunks via cosine similarity
-- 3. Passes those chunks as context to AI_COMPLETE to generate a grounded answer
--
-- Configure these variables for your environment:
SET schema = 'kouverk';
SET chunks_table = $schema || '.inequality_doc_chunks_with_embeddings';
SET question = 'What are the key findings about global wealth inequality between the richest and poorest countries?';

-- Step 1: Embed the question and find the top 3 matching text chunks by cosine similarity
WITH question_embedding AS (
    SELECT AI_EMBED(
        'snowflake-arctic-embed-m-v1.5',
        $question
    ) AS qvec
),
-- Step 2: Rank all text chunks by cosine similarity to the question
top_matches AS (
    SELECT
        c.text_content,
        c.page_number,
        c.element_index,
        c.chunk_type,
        VECTOR_COSINE_SIMILARITY(c.embedding, q.qvec) AS similarity
    FROM IDENTIFIER($chunks_table) c,
         question_embedding q
    WHERE c.chunk_type != 'IMAGE'
      AND c.embedding IS NOT NULL
    ORDER BY similarity DESC
    LIMIT 3
),
-- Step 3: Combine the top 3 chunks into a single context string
combined_context AS (
    SELECT LISTAGG(
        '[' || chunk_type || ' - Page ' || page_number || ', Element ' || element_index || ']:\n' || text_content,
        '\n\n---\n\n'
    ) WITHIN GROUP (ORDER BY similarity DESC) AS context
    FROM top_matches
)
-- Step 4: Use AI_COMPLETE to answer the question using the retrieved context (RAG pattern)
SELECT
    $question AS question,
    AI_COMPLETE(
        'mistral-large',
        'You are a helpful assistant answering questions about the World Inequality Report 2026. '
        || 'Use ONLY the provided context to answer. If the context does not contain enough information, say so.\n\n'
        || 'Context:\n' || context || '\n\n'
        || 'Question: ' || $question || '\n\n'
        || 'Answer:'
    ) AS answer,
    (SELECT ARRAY_AGG(OBJECT_CONSTRUCT(
        'page', page_number,
        'element_index', element_index,
        'chunk_type', chunk_type,
        'similarity', ROUND(similarity, 4),
        'preview', LEFT(text_content, 150)
    )) FROM top_matches) AS sources
FROM combined_context;
