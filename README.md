# docs-rag-service

A retrieval-augmented generation (RAG) backend for technical documentation, built with Java, Spring Boot and Spring AI. The goal is not just to answer questions over docs, but to **measure** how good the answers are and improve retrieval with evidence.

> **Status: work in progress.** Ingestion, embedding, vector storage and similarity search work. The `/ask` endpoint, evaluation harness and production features are next (see [Roadmap](#roadmap)).

## What it does today

1. **Reads** Markdown/text files from a `corpus/` folder.
2. **Splits** each file into chunks with Spring AI's `TokenTextSplitter`.
3. **Embeds** each chunk with OpenAI `text-embedding-3-small` (1536 dimensions).
4. **Stores** chunks and vectors in Postgres with the pgvector extension (HNSW index, cosine distance).
5. **Retrieves** the most similar chunks for a question via `VectorStore.similaritySearch`.

Every stored chunk carries metadata: `source` (file name), `chunk_index` and `total_chunks`. This will power citations later.

## Architecture

```
corpus/*.md
    |
    v
Read (TextReader) -> Split (TokenTextSplitter) -> Assign stable IDs
    |
    v
VectorStore.add()  --(auto-embeds via OpenAI)-->  Postgres + pgvector
                                                       |
Question --(auto-embedded)--> similaritySearch(topK) --+--> ranked chunks
```

## Tech stack

| Layer | Choice |
|---|---|
| Language / framework | Java 21, Spring Boot 4.x |
| AI integration | Spring AI 2.0.x |
| Embeddings | OpenAI `text-embedding-3-small` |
| Vector store | PostgreSQL + pgvector (Docker image `pgvector/pgvector`) |
| Build | Maven |

## Getting started

### Prerequisites
- Java 21
- Docker
- An OpenAI API key with some credit

### Run it

```bash
# 1. Start Postgres with pgvector (also creates the required extensions)
docker compose up -d

# 2. Provide your API key (never commit it)
export OPENAI_API_KEY=sk-...

# 3. Start the application
./mvnw spring-boot:run
```

Put the documents you want to index in `corpus/`, then run the ingestion service.

### Configuration

Key settings live in `src/main/resources/application.yml`:

```yaml
spring:
  ai:
    openai:
      api-key: ${OPENAI_API_KEY}
    vectorstore:
      pgvector:
        initialize-schema: true
        index-type: HNSW
        distance-type: COSINE_DISTANCE
        dimensions: 1536   # must match the embedding model
```

If you change the embedding model, update `dimensions` and recreate the `vector_store` table. Vectors from different models are not comparable, so re-ingest everything.

## Design decisions

**Idempotent ingestion.** Each chunk gets a deterministic UUID derived from `source#chunk_index`. Re-running ingestion replaces existing rows instead of creating duplicates. This was added after observing duplicate chunks crowding out other results: when three of the top four results were copies of the same chunk, the model would have received the same passage three times and little else.

**Metadata on every chunk.** `source`, `chunk_index` and `total_chunks` are stored so answers can cite where they came from.

## Findings so far

These are early observations from a single-file corpus (19 chunks), recorded as the baseline for later improvements:

- **Chunks cut across topics and sentences.** Default token-based splitting ignores headings, so one chunk can mix several topics, and a chunk can start with a pronoun ("It provides...") whose subject is in the previous chunk.
- **Mixed content in one file.** The sample file combined several documentation pages, so a chunk could span unrelated material (for example, event sourcing followed by a producer configuration reference).
- **Vector search always returns neighbours.** Even irrelevant chunks come back with a mid-range score, so a refusal strategy for unanswerable questions is needed.
- **Score gaps between top results can be small** (about 0.02), which makes ranking among the top few fragile.

Preliminary retrieval results (2 questions only; treat as illustrative, not as a benchmark):

| Question | Correct chunk's rank |
|---|---|
| What is Apache Kafka and what is it used for? | 2 |
| What is a topic in Kafka? | 1 |

Mean reciprocal rank on these two questions: 0.75. A proper golden set will replace this.

## Roadmap

- [x] Project setup: Spring Boot, Spring AI, pgvector in Docker
- [x] Chunking, embedding and storage with metadata
- [x] Idempotent ingestion (stable chunk IDs)
- [ ] `POST /ask`: retrieve, build a grounded prompt, call the chat model, return the answer with source citations
- [ ] **Evaluation harness** (Python): a golden set of questions with a `must_contain` phrase per question, scored with hit-rate@k and MRR, plus answer faithfulness and latency/cost
- [ ] **Corpus cleanup**: one file per page, boilerplate removed, line endings normalised, then re-measure
- [ ] **Better retrieval**: structure-aware (heading) splitting, chunk overlap, hybrid search (vector + Postgres full-text with rank fusion), reranking. Each change judged against the baseline
- [ ] **Production features**: refuse when nothing relevant is retrieved, semantic caching (Redis), request tracing, token and cost logging, rate limiting, CI gate that fails if eval scores drop
- [ ] Deployment on AWS

## Evaluation approach

Questions are stored with a short, distinctive phrase that must appear in the retrieved chunks, not with chunk numbers, because chunk indexes change whenever the chunking strategy changes. A question is a **hit** if any retrieved chunk contains the phrase (after whitespace normalisation). Unanswerable questions are included deliberately to test refusal behaviour.

```json
{"question": "What is a topic in Kafka?",
 "must_contain": "a topic is similar to a folder in a filesystem"}
```

## Project layout

```
corpus/                 source documents to index
db/init.sql             creates required Postgres extensions
docker-compose.yml      Postgres + pgvector
src/main/java/...       ingestion and retrieval code
```

## License

Add a license of your choice (MIT is a common default for portfolio projects).
