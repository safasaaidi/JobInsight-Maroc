
package ma.jobinsight;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import static org.apache.spark.sql.functions.*;

public class KafkaStreamingJob {

    public static void main(String[] args) throws Exception {

        // Initialise Spark pour traiter les données en streaming
        SparkSession spark = SparkSession.builder()
                .appName("JobInsight Kafka Streaming")
                .master("local[*]")
                .config("spark.sql.shuffle.partitions", "2")
                .getOrCreate();

        // Réduit les messages techniques affichés
        spark.sparkContext().setLogLevel("WARN");

        // Définit la structure JSON attendue pour chaque offre
        StructType jobSchema = new StructType()
                .add("title", DataTypes.StringType)
                .add("company", DataTypes.StringType)
                .add("city", DataTypes.StringType)
                .add("category", DataTypes.StringType)
                .add("work_mode", DataTypes.StringType);

        // Lit les messages du topic Kafka en continu
        Dataset<Row> kafkaStream = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", "job-offers")
                .option("startingOffsets", "earliest")
                .load();

        // Convertit les messages JSON en colonnes Spark
        Dataset<Row> jobs = kafkaStream
                .selectExpr("CAST(value AS STRING) AS json")
                .select(from_json(col("json"), jobSchema).alias("job"))
                .select("job.*");

        // Affiche les offres reçues dans la console
        StreamingQuery query = jobs.writeStream()
                .format("console")
                .outputMode("append")
                .option("truncate", "false")
                .option("checkpointLocation", "data/checkpoints/kafka-streaming")
                .start();

        // Maintient le traitement actif
        query.awaitTermination();
    }
}
