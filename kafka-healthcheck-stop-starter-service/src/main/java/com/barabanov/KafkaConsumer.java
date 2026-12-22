package com.barabanov;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;


@Slf4j
@Component
public class KafkaConsumer {


    @KafkaListener(topics = "CAR_TOPIC", properties = "spring.json.value.default.type=com.barabanov.Car")
    public void listenCarTopic(Car car) {
        log.info("Приехала машина: {}", car);
    }


    @KafkaListener(topics = "TRAIN_TOPIC", properties = "spring.json.value.default.type=com.barabanov.Train")
    public void listenTrainTopic(Train train) {
        log.info("Прибыл поезд: {}", train);
    }

}
