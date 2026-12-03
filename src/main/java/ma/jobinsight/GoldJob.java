
package ma.jobinsight;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class GoldJob {

    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Gold Analytics - JobInsight Maroc")
                .master("local[*]")
                .getOrCreate();

        // 1. Lire les donnees Silver
        Dataset<Row> silver = spark.read()
                .parquet("data/silver/jobs_cleaned");

        // 2. Afficher les donnees Silver
        System.out.println("\n========== DONNEES SILVER ==========");
        silver.show(5, false);

        // 3. Nombre d'offres par ville
        Dataset<Row> jobsByCity = silver
                .groupBy("city")
                .count();

        // 4. Afficher les resultats
        System.out.println("\n========== OFFRES PAR VILLE ==========");
        jobsByCity.show(20, false);

        // 5. Arreter Spark
        spark.stop();
    }
}
