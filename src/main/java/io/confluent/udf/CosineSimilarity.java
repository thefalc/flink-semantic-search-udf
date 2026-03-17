package io.confluent.udf;

import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.FunctionHint;
import org.apache.flink.table.functions.ScalarFunction;

/**
 * A Flink SQL scalar UDF that computes cosine similarity between two vectors.
 *
 * Usage in Flink SQL:
 *   SELECT COSINE_SIMILARITY(embedding, ARRAY[0.1, 0.2, 0.3]) FROM vector_test;
 */
@FunctionHint(
    output = @DataTypeHint("DOUBLE")
)
public class CosineSimilarity extends ScalarFunction {

    public Double eval(
            @DataTypeHint("ARRAY<DOUBLE>") Double[] vectorA,
            @DataTypeHint("ARRAY<DOUBLE>") Double[] vectorB) {

        if (vectorA == null || vectorB == null) {
            return null;
        }

        if (vectorA.length != vectorB.length) {
            return null;
        }

        if (vectorA.length == 0) {
            return null;
        }

        double dotProduct = 0.0;
        double normA = 0.0;
        double normB = 0.0;

        for (int i = 0; i < vectorA.length; i++) {
            if (vectorA[i] == null || vectorB[i] == null) {
                return null;
            }
            dotProduct += vectorA[i] * vectorB[i];
            normA += vectorA[i] * vectorA[i];
            normB += vectorB[i] * vectorB[i];
        }

        double denominator = Math.sqrt(normA) * Math.sqrt(normB);
        if (denominator == 0.0) {
            return 0.0;
        }

        return dotProduct / denominator;
    }
}
