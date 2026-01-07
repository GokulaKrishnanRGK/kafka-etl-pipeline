package com.gokul.kafkaetl;

import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class ProducerMain {

  public static void main(String[] args) throws Exception {
    String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "demo-topic");

    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

    props.put(ProducerConfig.ACKS_CONFIG, "all");
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

    try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
      for (int i = 0; i <= 10; i++) {
        String key = UUID.randomUUID().toString();
        String value = "Hello from the other side: " + i;
        int partition = (i % 2 == 0) ? 0 : 1;
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic, partition, key, value);
        producer.send(producerRecord, (metadata, exception) -> {
          if (exception != null) {
            exception.printStackTrace();
          } else {
            System.out.printf("Sent to %s-%d @ offset %d (key=%s)%n", metadata.topic(), metadata.partition(), metadata.offset(), key);
          }
        });
        Thread.sleep(300);
      }
      producer.flush();
    }

  }
}