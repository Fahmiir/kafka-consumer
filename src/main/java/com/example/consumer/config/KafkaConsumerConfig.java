package com.example.consumer.config;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import com.example.consumer.dto.OrderCreatedEvent;

@Configuration
public class KafkaConsumerConfig {

//    @Bean
//    public DefaultErrorHandler errorHandler() {
//
//        FixedBackOff fixedBackOff = new FixedBackOff(
//                1000L,
//                2
//        );
//
//        return new DefaultErrorHandler(fixedBackOff);
//    }

    @Bean
    public DefaultErrorHandler  errorHandler(KafkaTemplate<Object,Object> kafkaTemplate){ // Ini object yang akan menangani error yang terjadi saat @KafkaListener memproses record.

           DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer( // Setelah record gagal dan retry sudah habis, kirim record tersebut ke DLT.
                                                     kafkaTemplate,(record, exception)-> // Menentukan nama DLT
                                                         new TopicPartition(
                                                                 record.topic() + ".DLT", // Mengambil nama topic asal sekaligus membuat nama dlt.
                                                                       record.partition() // Mengambil nomor partition dari record asal.
                                                         )
                                                  );

           FixedBackOff fixedBackOff = new FixedBackOff(
                1000L,
                2
        );


           return new DefaultErrorHandler(
                recoverer,
                fixedBackOff
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> kafkaListenerContainerFactory(ConsumerFactory<String,OrderCreatedEvent> consumerFactory, DefaultErrorHandler errorHandler){
// Method ini membuat factory yang digunakan Spring untuk membuat Kafka Listener Container.
// Factory adalah object yang tugasnya membuat object lain.
// Listener Container adalah object yang menjalankan dan mengelola @KafkaListener Anda.
        // ConsumerFactory<String, OrderCreatedEvent> consumerFactor adalah factory untuk membuat Kafka Consumer.
        ConcurrentKafkaListenerContainerFactory<String, OrderCreatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory); // memberi tahu Factory bagaimana membuat Consumer.
        factory.setCommonErrorHandler(errorHandler); // memberi tahu Factory Kalau Listener mengalami error, gunakan errorHandler ini.
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE); // digunakan untuk menentukan cara Consumer melakukan ACK

        return factory;
    }

}
