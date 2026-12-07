
package ma.jobinsight;

import java.util.Properties;
import java.util.Scanner;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class KafkaProducerJob implements AutoCloseable {

    // Topic Kafka destiné aux offres d'emploi
    private static final String TOPIC = "job-offers";

    // Producer partagé par les méthodes de cette classe
    private final KafkaProducer<String, String> producer;

    // Initialise et configure la connexion au broker Kafka
    public KafkaProducerJob() {

        Properties properties = new Properties();

        // Adresse du broker Kafka
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

        // Sérialisation des clés et des messages en texte
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Fiabilité de l'envoi des messages
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        // Création du Producer
        producer = new KafkaProducer<>(properties);
    }

    // Reçoit une offre JSON et l'envoie au topic Kafka
    public void sendJob(String jobJson) {

        // Ignore les offres vides
        if (jobJson == null || jobJson.isBlank()) {
            System.out.println("Offre vide : envoi ignoré.");
            return;
        }

        // Prépare le message avec sa destination
        ProducerRecord<String, String> record =
                new ProducerRecord<>(TOPIC, jobJson);

        // Envoie le message et vérifie le résultat
        producer.send(record, (metadata, exception) -> {

            if (exception == null) {
                System.out.println("Offre envoyée avec succès !");
                System.out.println("Topic : " + metadata.topic());
                System.out.println("Partition : " + metadata.partition());
            } else {
                System.err.println("Erreur lors de l'envoi :");
                exception.printStackTrace();
            }
        });
    }

    // Attend les envois en attente puis ferme le Producer
    @Override
    public void close() {
        producer.flush();
        producer.close();
    }

    // Entrée provisoire pour recevoir des JSON depuis la console
    public static void main(String[] args) {

        try (
            Scanner scanner = new Scanner(System.in);
            KafkaProducerJob kafkaProducer = new KafkaProducerJob()
        ) {

            System.out.println("Prod{\"title\":\"Java Developer\",\"company\":\"JobInsight Maroc\",\"city\":\"Kenitra\",\"category\":\"IT\",\"work_mode\":\"Hybrid\"}ucer prêt. Entrez une offre JSON par ligne.");
            System.out.println("Tapez EXIT pour arrêter.");

            // Lit et transmet plusieurs offres successivement
            while (scanner.hasNextLine()) {

                String jobJson = scanner.nextLine();

                if (jobJson.equalsIgnoreCase("EXIT")) {
                    break;
                }

                kafkaProducer.sendJob(jobJson);
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
