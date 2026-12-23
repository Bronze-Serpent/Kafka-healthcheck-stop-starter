package com.barabanov;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import java.util.Properties;


@Slf4j
@Configuration
public class KafkaConsumer {


    @KafkaListener(topics = "CAR_TOPIC", properties = JacksonJsonDeserializer.VALUE_DEFAULT_TYPE + "=com.barabanov.Car")
    public void listenCarTopic(Car car) {
        log.info("Приехала машина: {}", car.model());
    }


    @KafkaListener(topics = "TRAIN_TOPIC", properties = JacksonJsonDeserializer.VALUE_DEFAULT_TYPE + "=com.barabanov.Train")
    public void listenTrainTopic(Train train) {
        log.info("Прибыл поезд: {}", train.trainModel());
    }


    @Bean
    public ConcurrentMessageListenerContainer<String, String> myKafkaContainer(ConsumerFactory<String, String> consumerFactory) {

        ContainerProperties containerProps = new ContainerProperties("AIRPLANE_TOPIC");

        Properties consumerOverrides = new Properties();
        consumerOverrides.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, Airplane.class.getName());
        containerProps.setKafkaConsumerProperties(consumerOverrides);

        containerProps.setMessageListener((MessageListener<String, Airplane>) record -> log.info("Самолёт: {} прилетел", record.value().id()));

        return new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
    }

}
