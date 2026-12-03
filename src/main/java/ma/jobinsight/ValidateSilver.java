
package ma.jobinsight;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class ValidateSilver {

    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("Validation Silver")
                .master("local[*]")
                .getOrCreate();

        // 1. Lire les donnees Silver
        Dataset<Row> silver = spark.read()
                .parquet("data/silver/jobs_cleaned");

        System.out.println("\n========== 1. NOMBRE TOTAL ==========");

        long total = silver.count();
        System.out.println("Nombre total d'offres : " + total);

        // 2. Verifier les valeurs nulles
        System.out.println("\n========== 2. VALEURS NULLes ==========");

        for (String column : silver.columns()) {

            long nullCount = silver.filter(
                    functions.col(column).isNull()
            ).count();

            System.out.println(column + " : " + nullCount + " valeurs nulles");
        }

        // 3. Verifier les doublons
        System.out.println("\n========== 3. DOUBLONS ==========");

        long duplicates = total - silver.dropDuplicates().count();

        System.out.println("Nombre de doublons exacts : " + duplicates);

        // 4. Verifier les dates
        System.out.println("\n========== 4. VALIDATION DES DATES ==========");

        long invalidDates = silver.filter(
                functions.col("date").isNull()
        ).count();

        System.out.println("Dates nulles ou non converties : " + invalidDates);

        // 5. Verifier les URLs
        System.out.println("\n========== 5. VALIDATION DES URLS ==========");

        long emptyUrls = silver.filter(
                functions.col("urls").isNull()
                .or(functions.size(functions.col("urls")).equalTo(0))
        ).count();

        System.out.println("Offres sans URL : " + emptyUrls);

        // 6. Afficher quelques exemples
        System.out.println("\n========== 6. APERCU DES DONNEES ==========");

        silver.show(10, false);

        System.out.println("\n========== SCHEMA SILVER ==========");

        silver.printSchema();

        System.out.println("\n========== VALIDATION TERMINEE ==========");

        spark.stop();
    }
}
