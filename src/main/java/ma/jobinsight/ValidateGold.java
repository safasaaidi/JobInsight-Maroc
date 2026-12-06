
package ma.jobinsight;

import static org.apache.spark.sql.functions.*;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public class ValidateGold {

    private static final String SILVER_PATH = "data/silver/jobs_cleaned";
    private static final String GOLD_PATH = "data/gold/jobs_enriched";

    public static void main(String[] args) throws Exception {

        SparkSession spark = SparkSession.builder()
                .appName("Validation Gold - JobInsight Maroc")
                .master("local[*]")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");
            
        try {
            Dataset<Row> silver = spark.read().parquet(SILVER_PATH);
            Dataset<Row> gold = spark.read().parquet(GOLD_PATH);
            
            long silverCount = silver.count();
            long goldCount = gold.count();
System.out.println("\n========== EXEMPLES SILVER ==========");

            silver.select(
    "title",
    "description",
    "category",
    "department",
    "function"
).show(20, false);
            System.out.println("\n========== 1. COMPARAISON SILVER / GOLD ==========");
            System.out.println("Nombre de lignes Silver : " + silverCount);
            System.out.println("Nombre de lignes Gold   : " + goldCount);

            if (silverCount == goldCount) {
                System.out.println("OK : le nombre de lignes est identique.");
            } else {
                System.out.println("ALERTE : le nombre de lignes a change.");
            }

            System.out.println("\n========== 2. TAUX DE VALEURS MANQUANTES ==========");

            String[] columns = {
                    "title", "company", "company_clean",
                    "location_original", "date", "description",
                    "category", "department", "function",
                    "work_mode", "job_family",
                    "country", "city", "region", "geo_quality",
                    "skills", "skills_count"
            };

            long total = gold.count();

            for (String name : columns) {
                if (hasColumn(gold, name)) {
                    long missing = gold.filter(
                            col(name).isNull()
                                    .or(trim(col(name).cast("string")).equalTo(""))
                    ).count();

                    double percentage = total == 0
                            ? 0.0
                            : 100.0 * missing / total;

                    System.out.printf(
                            "%-20s : %d valeurs manquantes (%.1f%%)%n",
                            name, missing, percentage
                    );
                } else {
                    System.out.println(name + " : colonne absente");
                }
            }

            System.out.println("\n========== 3. MODES DE TRAVAIL ==========");
            gold.groupBy("work_mode", "work_mode_source")
                    .count()
                    .orderBy(desc("count"))
                    .show(false);

            System.out.println("\n========== 4. QUALITE GEOGRAPHIQUE ==========");
            gold.groupBy("geo_quality")
                    .count()
                    .orderBy(desc("count"))
                    .show(false);

            long cityWithoutCountry = gold.filter(
                    col("city").isNotNull().and(col("country").isNull())
            ).count();

            long countryWithoutCity = gold.filter(
                    col("country").isNotNull().and(col("city").isNull())
            ).count();

            System.out.println("Villes sans pays : " + cityWithoutCountry);
            System.out.println("Pays sans ville : " + countryWithoutCity);

            System.out.println("\nExemples de villes sans pays :");
            gold.filter(col("city").isNotNull().and(col("country").isNull()))
                    .select("location_original", "city", "country", "geo_quality")
                    .show(20, false);

            System.out.println("\n========== 5. FAMILLES DE POSTES ==========");
            gold.groupBy("job_family")
                    .count()
                    .orderBy(desc("count"))
                    .show(false);

            long unclassified = gold.filter(
                    col("job_family").equalTo("Other / Unclassified")
            ).count();

            System.out.printf(
                    "Part non classee : %.1f%%%n",
                    total == 0 ? 0.0 : 100.0 * unclassified / total
            );

            System.out.println("\n========== 6. COMPETENCES ==========");
            gold.groupBy("skills_count")
                    .count()
                    .orderBy("skills_count")
                    .show(false);

            gold.select(
                    avg(col("skills_count")).alias("moyenne_competences"),
                    expr("percentile_approx(skills_count, 0.5)")
                            .alias("mediane_competences")
            ).show(false);

            System.out.println("\nTop competences :");
            gold.select(explode(col("skills")).alias("skill"))
                    .groupBy("skill")
                    .count()
                    .orderBy(desc("count"))
                    .show(30, false);

            System.out.println("\n========== 7. CATEGORY ET FUNCTION ==========");
            gold.groupBy("category").count().orderBy(desc("count")).show(20, false);
            gold.groupBy("function").count().orderBy(desc("count")).show(30, false);

            System.out.println("\n========== 8. ENTREPRISES ==========");
            gold.groupBy("company_clean")
                    .agg(
                            count(lit(1)).alias("offers"),
                            collect_set("company").alias("original_names")
                    )
                    .orderBy(desc("offers"))
                    .show(25, false);

            System.out.println("\n========== VALIDATION TERMINEE ==========");

        } finally {
            spark.stop();
        }
    }

    private static boolean hasColumn(Dataset<Row> df, String name) {
        for (String column : df.columns()) {
            if (column.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }
}
