package ma.jobinsight;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;

public class CleanJob {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
        .appName("JobInsight Maroc")
        .master("local[*]")
        .getOrCreate();
            //1.lire le fichier Bronze 
                Dataset<Row> df = spark.read().text("data/jobs.raw")
                .filter(functions.trim(functions.col("value")).notEqual(""));
            //2.separer les champs avec ||
                Dataset<Row> separated =df.select(
                    functions.split(df.col("value"),"\\|\\|").alias("fields")
                ); //ons uperimmer les ligen connetiet que des null 
            // 3. Extraire les 9 champs
            Dataset<Row> jobs = separated.select(
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(0), "^\\|?Titre\\s*:\\s*", "")).alias("title"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(1), "^Entreprise\\s*:\\s*", "")).alias("company"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(2), "^Ville\\s*:\\s*", "")).alias("city"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(3), "^Date\\s*:\\s*", "")).alias("date"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(4), "^Description\\s*:\\s*", "")).alias("description"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(5), "^Lien\\s*:\\s*", "")).alias("url"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(6), "^Catégorie\\s*:\\s*", "")).alias("category"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(7), "^Departement\\s*:\\s*", "")).alias("department"),
                functions.trim(functions.regexp_replace(separated.col("fields").getItem(8), "^Fonction\\s*:\\s*", "")).alias("function")
        );
        // on netoie les valeur manquant (vide -> null)
        for (String column : jobs.columns()) {
    jobs = jobs.withColumn(
        column,
        functions.when(
            functions.col(column).isNull()
                .or(functions.trim(functions.col(column)).equalTo("")),
            functions.lit(null)
        ).otherwise(functions.trim(functions.col(column)))
    );
        }
        //  Conversion des dates vers un format uniforme

// Remplacer +00:00 par Z
jobs = jobs.withColumn(
    "date_normalized",
    functions.regexp_replace(
        functions.col("date"),
        "\\+00:00$",
        "Z"
    )
);

// Convertir les différents formats
// Conversion des dates vers un format uniforme

jobs = jobs.withColumn(
    "date",
    functions.coalesce(

        // Date avec millisecondes et fuseau horaire
        functions.try_to_timestamp(
            functions.col("date"),
            functions.lit("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
        ),

        // Date sans millisecondes et fuseau horaire
        functions.try_to_timestamp(
            functions.col("date"),
            functions.lit("yyyy-MM-dd'T'HH:mm:ssXXX")
        ),

        // Timestamp Unix en secondes
        functions.expr(
            "timestamp_seconds(try_cast(date AS BIGINT))"
        )
    )
);
System.out.println("Nombre de dates non converties : " +
    jobs.filter(functions.col("date").isNull()).count()); 
// Supprimer la colonne temporaire
jobs = jobs.drop("date_normalized");
    // Regrouper les offres identiques et conserver toutes leurs URL
        jobs = jobs.groupBy(
        "title",
        "company",
        "city",
        "date",
        "description",
        "category",
        "department",
        "function"
    )
    .agg(
        functions.collect_set("url").alias("urls")
    );
// Enregistrer les données nettoyées dans la couche Silver
String outputPath = "data/silver/jobs_cleaned";

System.out.println("Dossier de travail : " +
    System.getProperty("user.dir"));

System.out.println("Début de l'enregistrement Silver...");

jobs.write()
    .mode("overwrite")
    .parquet(outputPath);

System.out.println("Enregistrement Silver terminé !");

// Afficher le schéma final
jobs.printSchema();

// Afficher les données nettoyées
jobs.show(40, false);

// Nombre d'offres uniques
System.out.println("Nombre d'offres uniques : " + jobs.count());


    }
}

