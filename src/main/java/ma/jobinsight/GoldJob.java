
package ma.jobinsight;

import static org.apache.spark.sql.functions.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;

public class GoldJob {

    private static final String SILVER_PATH = "data/silver/jobs_cleaned";
    private static final String CITIES_PATH = "data/ref/cities.csv";
    private static final String GOLD_PATH = "data/gold/jobs_enriched";

    private static final Map<String, String> COUNTRY_ALIASES = new LinkedHashMap<>();
    private static final Map<String, String> COUNTRY_CODES = new LinkedHashMap<>();
    private static final Map<String, String> SKILLS = new LinkedHashMap<>();

    // Caracteres accentues utilises pour normaliser les localisations.
    private static final String ACCENT_FROM =
            "àáâäãåèéêëìíîïòóôöõùúûüçñýÿ";
    private static final String ACCENT_TO =
            "aaaaaaeeeeiiiiooooouuuucnyy";

    static {
        COUNTRY_ALIASES.put("morocco", "Morocco");
        COUNTRY_ALIASES.put("maroc", "Morocco");
        COUNTRY_ALIASES.put("germany", "Germany");
        COUNTRY_ALIASES.put("deutschland", "Germany");
        COUNTRY_ALIASES.put("allemagne", "Germany");
        COUNTRY_ALIASES.put("netherlands", "Netherlands");
        COUNTRY_ALIASES.put("nederland", "Netherlands");
        COUNTRY_ALIASES.put("holland", "Netherlands");
        COUNTRY_ALIASES.put("united kingdom", "UK");
        COUNTRY_ALIASES.put("great britain", "UK");
        COUNTRY_ALIASES.put("england", "UK");
        COUNTRY_ALIASES.put("uk", "UK");
        COUNTRY_ALIASES.put("france", "France");
        COUNTRY_ALIASES.put("canada", "Canada");
        COUNTRY_ALIASES.put("switzerland", "Switzerland");
        COUNTRY_ALIASES.put("schweiz", "Switzerland");
        COUNTRY_ALIASES.put("suisse", "Switzerland");
        COUNTRY_ALIASES.put("united states", "USA");
        COUNTRY_ALIASES.put("united states of america", "USA");
        COUNTRY_ALIASES.put("usa", "USA");
        COUNTRY_ALIASES.put("belgium", "Belgium");
        COUNTRY_ALIASES.put("belgique", "Belgium");
        COUNTRY_ALIASES.put("united arab emirates", "UAE");
        COUNTRY_ALIASES.put("uae", "UAE");
        COUNTRY_ALIASES.put("spain", "Spain");
        COUNTRY_ALIASES.put("italy", "Italy");
        COUNTRY_ALIASES.put("ireland", "Ireland");
        COUNTRY_ALIASES.put("luxembourg", "Luxembourg");
        COUNTRY_ALIASES.put("austria", "Austria");
        COUNTRY_ALIASES.put("portugal", "Portugal");
        COUNTRY_ALIASES.put("tunisia", "Tunisia");

        COUNTRY_CODES.put("de", "Germany");
        COUNTRY_CODES.put("fr", "France");
        COUNTRY_CODES.put("uk", "UK");
        COUNTRY_CODES.put("gb", "UK");
        COUNTRY_CODES.put("nl", "Netherlands");
        COUNTRY_CODES.put("ch", "Switzerland");
        COUNTRY_CODES.put("be", "Belgium");
        COUNTRY_CODES.put("ae", "UAE");
        COUNTRY_CODES.put("es", "Spain");
        COUNTRY_CODES.put("it", "Italy");

        SKILLS.put("Python", "\\bpython\\b");
        SKILLS.put("Java", "\\bjava\\b");
        SKILLS.put("SQL", "\\bsql\\b");
        SKILLS.put("Scala", "\\bscala\\b");
        SKILLS.put("PySpark", "\\bpyspark\\b");
        SKILLS.put("Apache Spark", "\\bspark\\b|apache spark");
        SKILLS.put("Kafka", "\\bkafka\\b");
        SKILLS.put("Hadoop", "\\bhadoop\\b");
        SKILLS.put("Airflow", "\\bairflow\\b");
        SKILLS.put("dbt", "\\bdbt\\b");
        SKILLS.put("Databricks", "\\bdatabricks\\b");
        SKILLS.put("Snowflake", "\\bsnowflake\\b");
        SKILLS.put("BigQuery", "\\bbigquery\\b");
        SKILLS.put("PostgreSQL", "postgresql|\\bpostgres\\b");
        SKILLS.put("MySQL", "\\bmysql\\b");
        SKILLS.put("MongoDB", "\\bmongodb\\b");
        SKILLS.put("Oracle", "\\boracle\\b");
        SKILLS.put("AWS", "\\baws\\b|amazon web services");
        SKILLS.put("Azure", "\\bazure\\b|microsoft azure");
        SKILLS.put("GCP", "\\bgcp\\b|google cloud");
        SKILLS.put("Docker", "\\bdocker\\b");
        SKILLS.put("Kubernetes", "\\bkubernetes\\b|\\bk8s\\b");
        SKILLS.put("Terraform", "\\bterraform\\b");
        SKILLS.put("Linux", "\\blinux\\b");
        SKILLS.put("CI/CD", "\\bci/cd\\b|continuous integration|continuous delivery");
        SKILLS.put("Git", "\\bgit\\b|github|gitlab");
        SKILLS.put("JavaScript", "\\bjavascript\\b");
        SKILLS.put("TypeScript", "\\btypescript\\b");
        SKILLS.put("React", "\\breact(?:\\.js)?\\b");
        SKILLS.put("Angular", "\\bangular\\b");
        SKILLS.put("Node.js", "\\bnode\\.?js\\b");
        SKILLS.put("Spring", "\\bspring boot\\b|\\bspring framework\\b");
        SKILLS.put(".NET", "\\.net\\b|dotnet");
        SKILLS.put("C++", "\\bc\\+\\+\\b");
        SKILLS.put("C#", "\\bc#\\b|c sharp");
        SKILLS.put("Tableau", "\\btableau\\b");
        SKILLS.put("Power BI", "power ?bi");
        SKILLS.put("Looker", "\\blooker\\b");
        SKILLS.put("SAP", "\\bsap\\b");
        SKILLS.put("Salesforce", "\\bsalesforce\\b");
        SKILLS.put("TensorFlow", "\\btensorflow\\b");
        SKILLS.put("PyTorch", "\\bpytorch\\b");
        SKILLS.put("Machine Learning", "machine learning|apprentissage automatique");
        SKILLS.put("Deep Learning", "deep learning|apprentissage profond");
        SKILLS.put("Generative AI", "generative ai|genai|\\bllm\\b|large language model");
        SKILLS.put("NLP", "\\bnlp\\b|natural language processing|traitement du langage");
        SKILLS.put("Computer Vision", "computer vision|vision par ordinateur");
        SKILLS.put("MATLAB", "\\bmatlab\\b");
        SKILLS.put("Simulink", "\\bsimulink\\b");
        SKILLS.put("AUTOSAR", "\\bautosar\\b");
    }

    private static final String COUNTRY_ALTERNATION =
            COUNTRY_ALIASES.keySet().stream()
                    .sorted((a, b) -> Integer.compare(b.length(), a.length()))
                    .map(GoldJob::regexQuote)
                    .collect(Collectors.joining("|"));

    private static final String EXPLICIT_COUNTRY_PATTERN =
            "(?i)\\b(" + COUNTRY_ALTERNATION + ")\\b";

    private static final String ONLY_PATTERN =
            "(?i)^\\s*(us|" + COUNTRY_ALTERNATION + ")\\s+only\\s*$";

    private static final String COUNTRY_CODE_PATTERN =
            "(?i),\\s*(" +
                    COUNTRY_CODES.keySet().stream()
                            .map(GoldJob::regexQuote)
                            .collect(Collectors.joining("|")) +
                    ")\\s*$";

    private static final String CONTINENT_PATTERN =
            "(?i)\\b(europe|asia|africa|emea|apac|latin america|worldwide|global)\\b";

    private static final String REMOTE_PATTERN =
            "(?i)remote|homeoffice|home office|any office|anywhere|télétravail|teletravail";

public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .appName("Gold Analytics - JobInsight Maroc")
                .master("local[*]")
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        try {
            System.out.println("========== LECTURE SILVER ==========");

            Dataset<Row> silver = spark.read().parquet(SILVER_PATH);
            checkRequiredColumns(silver);

            long silverCount = silver.count();
            System.out.println("Nombre de lignes Silver : " + silverCount);

            Dataset<Row> gold = cleanColumns(silver)
                    .withColumnRenamed("city", "location_original");

            gold = addCompanyClean(gold);
            gold = addWorkMode(gold);
            gold = addJobFamily(gold);
            gold = addGeo(spark, gold);
            gold = addSkills(gold);

            gold = gold.withColumn(
                    "pub_month",
                    date_format(col("date"), "yyyy-MM")
            );

            gold = gold.withColumn(
                    "department",
                    when(
                            lower(trim(col("department"))).isin(
                                    "non précisé", "non precise", "non spécifié",
                                    "non specifie", "not specified", "n/a"
                            ),
                            lit(null).cast("string")
                    ).otherwise(trim(col("department")))
            );

            gold = gold.drop(
                    "location_lower", "loc_norm", "row_id",
                    "c_explicit", "c_only", "c_code",
                    "ref_city", "ref_country", "city_key", "rn"
            );

            gold.cache();

            System.out.println("\n========== DIAGNOSTICS GOLD ==========");
            printGeoChecks(gold);
            printDescriptionDiagnostics(gold);
            printDateDiagnostics(gold);
            printFunctionDiagnostics(gold);
            printAnalyses(gold);
            printDuplicateChecks(gold);
            printJobFamilyChecks(gold);
            printCompanyChecks(gold);

            writeGold(spark, gold);

            System.out.println("\n========== VERIFICATION APRES ECRITURE ==========");
            Dataset<Row> savedGold = spark.read().parquet(GOLD_PATH);
            long savedCount = savedGold.count();

            System.out.println("Nombre de lignes Silver : " + silverCount);
            System.out.println("Nombre de lignes Gold avant ecriture : " + gold.count());
            System.out.println("Nombre de lignes Gold apres relecture : " + savedCount);

            if (gold.count() == savedCount) {
                System.out.println("VERIFICATION REUSSIE : le nombre de lignes est identique.");
            } else {
                System.out.println("ERREUR : le nombre de lignes apres relecture est different.");
            }

            savedGold.printSchema();

        } finally {
            spark.catalog().clearCache();
            spark.stop();
        }
    }

    // ------------------------------------------------------------
    // NETTOYAGE GENERAL
    // ------------------------------------------------------------
    private static Dataset<Row> cleanColumns(Dataset<Row> df) {
        for (String name : new String[]{"title", "company", "description",
                "category", "department", "function"}) {
            if (hasColumn(df, name)) {
                df = df.withColumn(
                        name,
                        when(trim(col(name)).equalTo(""), lit(null).cast("string"))
                                .otherwise(trim(col(name)))
                );
            }
        }
        return df;
    }

    private static boolean hasColumn(Dataset<Row> df, String name) {
        for (String column : df.columns()) {
            if (column.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    private static void checkRequiredColumns(Dataset<Row> df) {
        String[] required = {
                "title", "company", "city", "date", "description",
                "category", "department", "function"
        };

        for (String name : required) {
            if (!hasColumn(df, name)) {
                throw new IllegalArgumentException(
                        "Colonne obligatoire absente de Silver : " + name
                );
            }
        }
    }

    // ------------------------------------------------------------
    // NORMALISATION ENTREPRISE
    // ------------------------------------------------------------
    private static Dataset<Row> addCompanyClean(Dataset<Row> df) {
        return df.withColumn(
                "company_clean",
                trim(regexp_replace(
                        lower(translate(coalesce(col("company"), lit("")),
                                ACCENT_FROM, ACCENT_TO)),
                        "[^a-z0-9]+",
                        " "
                ))
        );
    }

    // ------------------------------------------------------------
    // MODE DE TRAVAIL
    // ------------------------------------------------------------
    private static Dataset<Row> addWorkMode(Dataset<Row> df) {

        Column location = lower(coalesce(col("location_original"), lit("")));
        Column title = lower(coalesce(col("title"), lit("")));
        Column description = lower(coalesce(col("description"), lit("")));

        String hybridFlexible =
                "hybrid|hybride|flexible work|flexible working";
        String remoteFlexible =
                "remote|home.?office|work from home|télétravail|teletravail|"
                        + "fully distributed|distributed team|anywhere";
        String onsiteFlexible =
                "on[- ]?site|onsite|on premises|présentiel|presentiel";

        String hybridDescription =
                "hybrid|hybride|\\d+\\s+days?\\s+(in the office|at the office)|"
                        + "\\d+\\s+jours?\\s+(au bureau|sur site)";
        String remoteDescription =
                "fully remote|100\\s*%\\s*remote|fully work from home|"
                        + "entièrement à distance|entierement a distance|"
                        + "full remote|remote position|télétravail à 100";
        String onsiteDescription =
                "on[- ]?site position|work on site|office[- ]based|"
                        + "working from the office|poste en présentiel|"
                        + "travail en présentiel";

        Column hybridLocTitle =
                location.rlike(hybridFlexible).or(title.rlike(hybridFlexible));
        Column remoteLocTitle =
                location.rlike(remoteFlexible).or(title.rlike(remoteFlexible));
        Column onsiteLocTitle =
                location.rlike(onsiteFlexible).or(title.rlike(onsiteFlexible));

        Column hybridDesc = description.rlike(hybridDescription);
        Column remoteDesc = description.rlike(remoteDescription);
        Column onsiteDesc = description.rlike(onsiteDescription);

        Column mode = when(hybridLocTitle.or(hybridDesc), "Hybrid")
                .when(remoteLocTitle.or(remoteDesc), "Remote")
                .when(onsiteLocTitle.or(onsiteDesc), "On-site")
                .otherwise("Unknown");

        Column source = when(hybridLocTitle, "location/title")
                .when(remoteLocTitle, "location/title")
                .when(onsiteLocTitle, "location/title")
                .when(hybridDesc, "description")
                .when(remoteDesc, "description")
                .when(onsiteDesc, "description")
                .otherwise("none");

        return df.withColumn("work_mode", mode)
                .withColumn("work_mode_source", source);
    }

    // ------------------------------------------------------------
    // FAMILLE DU POSTE
    // ------------------------------------------------------------
    private static Dataset<Row> addJobFamily(Dataset<Row> df) {

        Column title = lower(coalesce(col("title"), lit("")));
        Column department = lower(coalesce(col("department"), lit("")));
        Column description = lower(coalesce(col("description"), lit("")));

        Column familyFromTitle =
                when(title.rlike("data engineer|data engineering|big data|data platform|"
                        + "data pipeline|data infrastructure"), "Data Engineering")
                .when(title.rlike("data scientist|machine learning engineer|"
                        + "deep learning|artificial intelligence|\\bai engineer\\b|"
                        + "computer vision|nlp engineer"), "Data Science / AI")
                .when(title.rlike("devops|\\bdevsecops\\b|cloud engineer|site reliability|"
                        + "\\bsre\\b|platform engineer|security engineer|cybersecurity|"
                        + "infrastructure engineer"), "DevOps / Cloud / Security")
                .when(title.rlike("signal processing|flight control|\\bgnc\\b|"
                        + "electrical engineer|electronics engineer|embedded|"
                        + "hardware|aerospace|automotive engineer|rf engineer|"
                        + "firmware|systems engineer"), "Hardware / Embedded / Aerospace")
                .when(title.rlike("software engineer|software developer|full.?stack|"
                        + "backend|frontend|web developer|application developer|"
                        + "api developer|programmer"), "Software Development")
                .when(title.rlike("data analyst|business intelligence|\\bbi analyst\\b|"
                        + "analytics|reporting analyst"), "Analytics / BI")
                .when(title.rlike("talent acquisition|recruiter|human resources|\\bhr\\b|"
                        + "people partner|accountant|accounting|financial analyst|"
                        + "finance|treasury|payroll|legal counsel|juriste|"
                        + "contrôleur de gestion|controleur de gestion"), "Finance / HR / Legal")
                .when(title.rlike("marketing|communication|brand manager|growth|"
                        + "account executive|sales|business development|"
                        + "key account|commercial|partnership manager"), "Sales / Marketing")
                .when(title.rlike("product manager|product owner|product designer|"
                        + "project manager|project coordinator|\\bpmo\\b|"
                        + "chef de projet|scrum master"), "Product / Project")
                .when(title.rlike("logistics|supply chain|operations|"
                        + "conducteur de travaux|warehouse|procurement|"
                        + "production manager"), "Operations / Logistics")
                .when(title.rlike("consultant|consulting|\\berp\\b|functional support|"
                        + "sap consultant|business analyst consultant"), "Consulting / ERP")
                .when(title.rlike("product support|technical support|"
                        + "customer support|help.?desk|support engineer"), "IT Support")
                .otherwise(lit(null).cast("string"));

        // Le departement et la description ne servent qu'en second recours.
        Column familyFromSecondary =
                when(department.rlike("human resources|\\bhr\\b|talent|recruit"),
                        "Finance / HR / Legal")
                .when(department.rlike("finance|accounting|legal|juridique"),
                        "Finance / HR / Legal")
                .when(department.rlike("sales|marketing|commercial"),
                        "Sales / Marketing")
                .when(department.rlike("devops|cloud|security|infrastructure"),
                        "DevOps / Cloud / Security")
                .when(department.rlike("logistics|operations|supply chain"),
                        "Operations / Logistics")
                .when(description.rlike("data engineering|data pipelines|apache spark|pyspark"),
                        "Data Engineering")
                .when(description.rlike("machine learning|deep learning|artificial intelligence"),
                        "Data Science / AI")
                .when(description.rlike("devops|kubernetes|terraform|cloud infrastructure"),
                        "DevOps / Cloud / Security")
                .otherwise("Other / Unclassified");

        return df.withColumn(
                "job_family",
                coalesce(familyFromTitle, familyFromSecondary)
        );
    }

    // ------------------------------------------------------------
    // ENRICHISSEMENT GEOGRAPHIQUE
    // ------------------------------------------------------------
    private static Dataset<Row> addGeo(SparkSession spark, Dataset<Row> df) {

        Column loc = col("location_original");

        df = df.withColumn(
                        "location_lower",
                        lower(trim(coalesce(col("location_original"), lit(""))))
                )
                .withColumn(
                        "loc_norm",
                        trim(regexp_replace(
                                translate(col("location_lower"), ACCENT_FROM, ACCENT_TO),
                                "[^\\p{L}\\p{N}]+",
                                " "
                        ))
                )
                .withColumn("row_id", monotonically_increasing_id());

        Column onlyRaw = regexp_extract(loc, ONLY_PATTERN, 1);

        df = df.withColumn(
                        "c_explicit",
                        mapValue(
                                regexp_extract(loc, EXPLICIT_COUNTRY_PATTERN, 1),
                                COUNTRY_ALIASES
                        )
                )
                .withColumn(
                        "c_only",
                        when(lower(onlyRaw).equalTo("us"), "USA")
                                .otherwise(mapValue(onlyRaw, COUNTRY_ALIASES))
                )
                .withColumn(
                        "c_code",
                        mapValue(
                                regexp_extract(loc, COUNTRY_CODE_PATTERN, 1),
                                COUNTRY_CODES
                        )
                );

        Dataset<Row> cities = spark.read()
                .option("header", "true")
                .option("encoding", "UTF-8")
                .csv(CITIES_PATH)
                .select(
                        trim(regexp_replace(
                                translate(lower(col("city_key")), ACCENT_FROM, ACCENT_TO),
                                "[^\\p{L}\\p{N}]+",
                                " "
                        )).alias("city_key"),
                        col("city").alias("ref_city"),
                        col("country").alias("ref_country")
                )
                .filter(col("city_key").isNotNull().and(not(col("city_key").equalTo(""))))
                .dropDuplicates("city_key");

        Column containsCity = expr(
                "instr(concat(' ', loc_norm, ' '), concat(' ', city_key, ' ')) > 0"
        );

        Dataset<Row> joined = df.join(broadcast(cities), containsCity, "left");

        WindowSpec bestMatch = Window.partitionBy("row_id")
                .orderBy(length(col("city_key")).desc_nulls_last());

        df = joined.withColumn("rn", row_number().over(bestMatch))
                .filter(col("rn").equalTo(1));

        df = df.withColumn(
                "country",
                coalesce(col("c_explicit"), col("c_only"),
                        col("c_code"), col("ref_country"))
        );

        Column part0 = trim(split(loc, ",").getItem(0));

        Column fallbackCity = when(
                col("country").isNotNull()
                        .and(part0.isNotNull())
                        .and(part0.notEqual(""))
                        .and(not(part0.rlike("[0-9]")))
                        .and(not(part0.rlike(EXPLICIT_COUNTRY_PATTERN)))
                        .and(not(part0.rlike("(?i)\\b(only|remote|hybrid|anywhere|office|hq)\\b"))),
                part0
        );

        df = df.withColumn("city", coalesce(col("ref_city"), fallbackCity));

        Column part1 = trim(split(loc, ",").getItem(1));

        df = df.withColumn(
                "region",
                when(
                        col("country").isNotNull()
                                .and(col("ref_city").isNotNull())
                                .and(lower(part0).equalTo(lower(col("ref_city"))))
                                .and(part1.isNotNull())
                                .and(part1.notEqual(""))
                                .and(not(part1.rlike("[0-9]")))
                                .and(not(part1.rlike("^[A-Za-z]{2}$")))
                                .and(not(part1.rlike(EXPLICIT_COUNTRY_PATTERN))),
                        part1
                )
        );

        df = df.withColumn(
                "geo_quality",
                when(loc.isNull().or(trim(loc).equalTo("")), "missing")
                        .when(col("c_only").isNotNull(), "country_restriction")
                        .when(col("c_explicit").isNotNull().or(col("c_code").isNotNull()),
                                "explicit_country")
                        .when(col("ref_country").isNotNull(), "inferred_from_city")
                        .when(col("loc_norm").rlike(CONTINENT_PATTERN), "continent_only")
                        .when(col("location_lower").rlike(REMOTE_PATTERN), "remote_no_location")
                        .otherwise("unknown")
        );

        return df;
    }

    // ------------------------------------------------------------
    // COMPETENCES
    // ------------------------------------------------------------
    private static Dataset<Row> addSkills(Dataset<Row> df) {

        Column text = lower(concat_ws(
                " ",
                coalesce(col("title"), lit("")),
                coalesce(col("description"), lit(""))
        ));

        Column[] detected = SKILLS.entrySet().stream()
                .map(entry -> when(text.rlike(entry.getValue()), lit(entry.getKey())))
                .toArray(Column[]::new);

        df = df.withColumn("skills", array_compact(array(detected)));

        return df.withColumn("skills_count", size(col("skills")));
    }

    // ------------------------------------------------------------
    // OUTILS
    // ------------------------------------------------------------
    private static Column mapValue(Column raw, Map<String, String> mapping) {

        Column normalized = lower(trim(raw));
        Column result = null;

        for (Map.Entry<String, String> entry : mapping.entrySet()) {
            Column condition = normalized.equalTo(entry.getKey());

            result = (result == null)
                    ? when(condition, entry.getValue())
                    : result.when(condition, entry.getValue());
        }

        return result;
    }

    private static String regexQuote(String value) {
        return java.util.regex.Pattern.quote(value);
    }

    // ------------------------------------------------------------
    // ECRITURE GOLD
    // ------------------------------------------------------------
    private static void writeGold(SparkSession spark, Dataset<Row> gold) throws Exception {

        System.out.println("\n========== ECRITURE GOLD ==========");

        long countBefore = gold.count();
        System.out.println("Lignes a enregistrer : " + countBefore);

        Path output = new Path(GOLD_PATH);
        FileSystem fs = output.getFileSystem(spark.sparkContext().hadoopConfiguration());

        if (fs.exists(output)) {
            System.out.println("Ancien dossier Gold detecte : suppression avant ecriture.");
            if (!fs.delete(output, true)) {
                throw new IllegalStateException(
                        "Impossible de supprimer l'ancien dossier Gold : " + GOLD_PATH
                );
            }
        }

        gold.coalesce(1)
                .write()
                .mode("overwrite")
                .parquet(GOLD_PATH);

        if (!fs.exists(output)) {
            throw new IllegalStateException("Le dossier Gold n'a pas ete cree.");
        }

        System.out.println("Ecriture terminee : " + GOLD_PATH);
    }

    // ------------------------------------------------------------
    // CONTROLES GEOGRAPHIQUES
    // ------------------------------------------------------------
    private static void printGeoChecks(Dataset<Row> gold) {

        long total = gold.count();
        long withCountry = gold.filter(col("country").isNotNull()).count();
        long withCity = gold.filter(col("city").isNotNull()).count();
        long withRegion = gold.filter(col("region").isNotNull()).count();
        long cityWithoutCountry = gold.filter(
                col("city").isNotNull().and(col("country").isNull())
        ).count();

        System.out.println("\n========== COUVERTURE GEO ==========");
        System.out.printf("Total : %d%n", total);

        if (total > 0) {
            System.out.printf("Pays : %d (%.1f%%)%n",
                    withCountry, 100.0 * withCountry / total);
            System.out.printf("Villes : %d (%.1f%%)%n",
                    withCity, 100.0 * withCity / total);
            System.out.printf("Regions : %d (%.1f%%)%n",
                    withRegion, 100.0 * withRegion / total);
        }

        System.out.println("Villes sans pays : " + cityWithoutCountry);

        gold.groupBy("geo_quality")
                .count()
                .orderBy(desc("count"))
                .show(false);

        gold.filter(col("city").isNotNull().and(col("country").isNull()))
                .select("location_original", "city", "country", "geo_quality")
                .show(30, false);

        gold.filter(col("country").isNull())
                .groupBy("location_original", "geo_quality")
                .count()
                .orderBy(desc("count"))
                .show(40, false);
    }

    // ------------------------------------------------------------
    // QUALITE DES DESCRIPTIONS
    // ------------------------------------------------------------
    private static void printDescriptionDiagnostics(Dataset<Row> gold) {

        System.out.println("\n========== QUALITE DES DESCRIPTIONS ==========");

        gold.select(
                count(lit(1)).alias("total"),
                count(col("description")).alias("descriptions_non_nulles"),
                avg(length(col("description"))).alias("longueur_moyenne"),
                expr("percentile_approx(length(description), 0.5)").alias("longueur_mediane"),
                sum(when(length(col("description")).lt(300), 1).otherwise(0))
                        .alias("descriptions_moins_300_caracteres")
        ).show(false);

        gold.filter(col("description").isNull())
                .select("title", "company")
                .show(20, false);
    }

    // ------------------------------------------------------------
    // DIAGNOSTIC DES DATES
    // ------------------------------------------------------------
    private static void printDateDiagnostics(Dataset<Row> gold) {

        System.out.println("\n========== DIAGNOSTIC DES DATES ==========");

        gold.select(
                min(col("date")).alias("date_min"),
                max(col("date")).alias("date_max"),
                sum(when(col("date").isNull(), 1).otherwise(0)).alias("dates_nulles")
        ).show(false);

        System.out.println("Nombre d'offres par jour :");
        gold.groupBy(to_date(col("date")).alias("publication_day"))
                .count()
                .orderBy(desc("count"))
                .show(20, false);

        System.out.println("Entreprises les plus presentes en novembre 2026 :");
        gold.filter(col("pub_month").equalTo("2026-11"))
                .groupBy("company")
                .count()
                .orderBy(desc("count"))
                .show(20, false);
    }

    // ------------------------------------------------------------
    // DISTRIBUTION DE FUNCTION
    // ------------------------------------------------------------
    private static void printFunctionDiagnostics(Dataset<Row> gold) {

        System.out.println("\n========== DISTRIBUTION FUNCTION ==========");

        gold.groupBy("function")
                .count()
                .orderBy(desc("count"))
                .show(40, false);
    }

    // ------------------------------------------------------------
    // DOUBLONS
    // ------------------------------------------------------------
    private static void printDuplicateChecks(Dataset<Row> gold) {

        System.out.println("\n========== DOUBLONS AVEC DATE ==========");

        Dataset<Row> withDate = gold.groupBy(
                "title", "company", "location_original", "date", "description"
        ).count().filter(col("count").gt(1));

        showDuplicateSummary(withDate);

        System.out.println("\n========== DOUBLONS SANS DATE ==========");

        Dataset<Row> withoutDate = gold.groupBy(
                "title", "company", "location_original", "description"
        ).agg(
                count(lit(1)).alias("count"),
                countDistinct(to_date(col("date"))).alias("different_dates"),
                min(col("date")).alias("first_date"),
                max(col("date")).alias("last_date")
        ).filter(col("count").gt(1));

        showDuplicateSummary(withoutDate);

        withoutDate.orderBy(desc("count"))
                .show(30, false);
    }

    private static void showDuplicateSummary(Dataset<Row> duplicates) {

        long groups = duplicates.count();

        Row summary = duplicates
                .agg(sum(col("count").minus(lit(1))).alias("extra_rows"))
                .first();

        long extraRows = summary.isNullAt(0) ? 0L : ((Number) summary.get(0)).longValue();

        System.out.println("Groupes : " + groups);
        System.out.println("Lignes supplementaires : " + extraRows);
    }

    // ------------------------------------------------------------
    // CONTROLE DES FAMILLES
    // ------------------------------------------------------------
    private static void printJobFamilyChecks(Dataset<Row> gold) {

        System.out.println("\n========== FAMILLES DE POSTES ==========");

        gold.groupBy("job_family")
                .count()
                .orderBy(desc("count"))
                .show(false);

        gold.filter(col("job_family").equalTo("Other / Unclassified"))
                .select("title", "department")
                .show(60, false);
    }

    // ------------------------------------------------------------
    // ENTREPRISES
    // ------------------------------------------------------------
    private static void printCompanyChecks(Dataset<Row> gold) {

        System.out.println("\n========== NORMALISATION ENTREPRISES ==========");

        gold.groupBy("company_clean")
                .agg(
                        count(lit(1)).alias("offers"),
                        collect_set("company").alias("original_names")
                )
                .orderBy(desc("offers"))
                .show(30, false);

        long total = gold.count();
        long topFive = gold.groupBy("company_clean")
                .count()
                .orderBy(desc("count"))
                .limit(5)
                .agg(sum("count"))
                .first()
                .getLong(0);

        if (total > 0) {
            System.out.printf("Part des 5 premieres entreprises : %.1f%%%n",
                    100.0 * topFive / total);
        }
    }

    // ------------------------------------------------------------
    // ANALYSES METIER
    // ------------------------------------------------------------
    private static void printAnalyses(Dataset<Row> gold) {

        System.out.println("\n========== OFFRES PAR MODE DE TRAVAIL ==========");
        gold.groupBy("work_mode", "work_mode_source")
                .count()
                .orderBy(desc("count"))
                .show(false);

        System.out.println("\n========== OFFRES PAR PAYS ==========");
        gold.groupBy("country").count().orderBy(desc("count")).show(30, false);

        System.out.println("\n========== OFFRES PAR VILLE ==========");
        gold.groupBy("city").count().orderBy(desc("count")).show(30, false);

        System.out.println("\n========== OFFRES PAR REGION ==========");
        gold.groupBy("region").count().orderBy(desc("count")).show(30, false);

        System.out.println("\n========== PAYS x MODE DE TRAVAIL ==========");
        gold.groupBy("country")
                .pivot("work_mode")
                .count()
                .na().fill(0)
                .show(30, false);

        System.out.println("\n========== CATEGORY : CONTROLE DES VALEURS ==========");
        gold.groupBy("category").count().orderBy(desc("count")).show(20, false);

        System.out.println("\n========== FAMILLES DE POSTES ==========");
        gold.groupBy("job_family").count().orderBy(desc("count")).show(false);

        System.out.println("\n========== DEPARTEMENTS ==========");
        gold.groupBy("department").count().orderBy(desc("count")).show(25, false);

        System.out.println("\n========== OFFRES PAR MOIS ==========");
        gold.groupBy("pub_month").count().orderBy("pub_month").show(36, false);

        System.out.println("\n========== TOP 15 ENTREPRISES ==========");
        gold.groupBy("company").count().orderBy(desc("count")).show(15, false);

        System.out.println("\n========== TOP COMPETENCES ==========");
        gold.select(explode(col("skills")).alias("skill"))
                .groupBy("skill")
                .count()
                .orderBy(desc("count"))
                .show(40, false);

        System.out.println("\n========== NOMBRE DE COMPETENCES PAR OFFRE ==========");
        gold.groupBy("skills_count")
                .count()
                .orderBy("skills_count")
                .show(false);

        System.out.println("\n========== APERCU GOLD ==========");
        gold.select(
                "title", "company", "company_clean",
                "location_original", "work_mode", "work_mode_source",
                "job_family", "country", "city", "region",
                "geo_quality", "skills", "skills_count", "pub_month"
        ).show(20, false);
    }
}
