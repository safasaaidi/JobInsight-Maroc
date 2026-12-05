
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

        // 2. Conserver la localisation originale
        Dataset<Row> gold = silver.withColumnRenamed(
                "city",
                "location_original"
        );

        // 3. Normaliser le texte pour les recherches
        Dataset<Row> locations = gold.withColumn(
                "location_lower",
                functions.lower(functions.trim(
                        functions.col("location_original")
                ))
        );

        // 4. Identifier le mode de travail
        gold = locations.withColumn(
                "work_mode",
                functions.when(
                        functions.col("location_lower").rlike("remote"),
                        "Remote"
                ).when(
                        functions.col("location_lower").rlike("hybrid"),
                        "Hybrid"
                ).when(
                        functions.col("location_lower")
                                .rlike("on[- ]?site"),
                        "On-site"
                ).otherwise("Unknown")
        );

        // 5. Extraire le pays avec Regex
        String countryPattern =
                "(?i)(?:^|,\\s*)(Morocco|Maroc|Germany|Deutschland|" +
                "Netherlands|Nederland|UK|United Kingdom|France|" +
                "Canada|Switzerland|Schweiz|United States|USA)$";

        gold = gold.withColumn(
                "country_raw",
                functions.regexp_extract(
                        functions.col("location_original"),
                        countryPattern,
                        1
                )
        );

        // 6. Normaliser les noms des pays
        gold = gold.withColumn(
                "country",
                functions.when(
                        functions.col("country_raw")
                                .rlike("(?i)^(Morocco|Maroc)$"),
                        "Morocco"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^(Germany|Deutschland)$"),
                        "Germany"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^(Netherlands|Nederland)$"),
                        "Netherlands"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^(UK|United Kingdom)$"),
                        "UK"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^France$"),
                        "France"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^Canada$"),
                        "Canada"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^(Switzerland|Schweiz)$"),
                        "Switzerland"
                ).when(
                        functions.col("country_raw")
                                .rlike("(?i)^(United States|USA)$"),
                        "USA"
                ).otherwise(functions.lit(null))
        );

        // 7. Extraire la ville avec Regex
        // Format : Ville, Region, Pays
        // Format : Ville, Pays

        String cityPattern =
                "(?i)^\\s*([^,;0-9]+?)\\s*,";

        gold = gold.withColumn(
                "city",
                functions.when(
                        functions.col("country").isNotNull()
                        .and(functions.col("location_original")
                                .rlike("^[^;]+$")),
                        functions.trim(
                                functions.regexp_extract(
                                        functions.col("location_original"),
                                        cityPattern,
                                        1
                                )
                        )
                ).otherwise(functions.lit(null))
        );

        // 8. Extraire la region avec Regex
        // Format : Ville, Region, Pays

        String regionPattern =
                "(?i)^\\s*[^,;]+,\\s*([^,;]+),\\s*" +
                "(?:Morocco|Maroc|Germany|Deutschland|" +
                "Netherlands|Nederland|UK|United Kingdom|France|" +
                "Canada|Switzerland|Schweiz|United States|USA)\\s*$";

        gold = gold.withColumn(
                "region",
                functions.when(
                        functions.col("country").isNotNull()
                        .and(functions.col("location_original")
                                .rlike("^[^;]+$")),
                        functions.trim(
                                functions.regexp_extract(
                                        functions.col("location_original"),
                                        regionPattern,
                                        1
                                )
                        )
                ).otherwise(functions.lit(null))
        );

        // 9. Afficher les offres par mode de travail
        System.out.println("\n========== OFFRES PAR MODE DE TRAVAIL ==========");

        gold.groupBy("work_mode")
                .count()
                .show(false);

        // 10. Afficher les offres par pays
        System.out.println("\n========== OFFRES PAR PAYS ==========");

        gold.groupBy("country")
                .count()
                .orderBy(functions.desc("count"))
                .show(30, false);

        // 11. Afficher les offres par ville
        System.out.println("\n========== OFFRES PAR VILLE ==========");

        gold.groupBy("city")
                .count()
                .orderBy(functions.desc("count"))
                .show(30, false);

        // 12. Afficher les offres par region
        System.out.println("\n========== OFFRES PAR REGION ==========");

        gold.groupBy("region")
                .count()
                .orderBy(functions.desc("count"))
                .show(30, false);

        // 13. Afficher un apercu des donnees Gold
        System.out.println("\n========== DONNEES GOLD ==========");

        gold.select(
                "title",
                "company",
                "location_original",
                "work_mode",
                "country",
                "city",
                "region"
        ).show(20, false);

        // 14. Afficher le schema final
        System.out.println("\n========== SCHEMA GOLD ==========");

        gold.printSchema();

        // 15. Arreter Spark
        spark.stop();
    }
}
