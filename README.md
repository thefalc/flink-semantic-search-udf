# Flink Semantic Search UDF

A Flink SQL scalar UDF that computes cosine similarity between two vectors. Designed for use with Confluent Cloud Flink SQL to enable semantic search over embeddings.

## Build

Requires Java 11+ and Maven.

```bash
mvn clean package
```

This produces a shaded JAR at `target/flink-semantic-search-udf-1.0.0.jar`.

## Usage

Once the UDF is registered in your Flink environment, use it in SQL:

```sql
SELECT COSINE_SIMILARITY(embedding, ARRAY[0.1, 0.2, 0.3])
FROM vector_test;
```

The function returns a `DOUBLE` between -1 and 1, where 1 means identical direction. Returns `null` if either input is null, vectors have different lengths, or any element is null.
