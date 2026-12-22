package com.barabanov.starters.switchRunningType.managers.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;


@Slf4j
@RequiredArgsConstructor
public class KafkaContainerHaltingPostProcessor implements BeanPostProcessor {

    private final IdHolder<String> kafkaStoppedContainerIdHolder;


    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {

        if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> kafkaListenerContainerFactory) {
            kafkaListenerContainerFactory.setContainerCustomizer((kafkaListenerContainer -> {
                log.info("KafkaContainer с listenerId {} установлен autoStartup = false", kafkaListenerContainer.getListenerId());
                kafkaListenerContainer.setAutoStartup(false);

                kafkaStoppedContainerIdHolder.add(kafkaListenerContainer.getListenerId());
            }));
        }

        if (bean instanceof MessageListenerContainer messageListenerContainer) {
            log.info("KafkaContainer с listenerId {} установлен autoStartup = false", messageListenerContainer.getListenerId());
            messageListenerContainer.setAutoStartup(false);

            kafkaStoppedContainerIdHolder.add(messageListenerContainer.getListenerId());
        }

        return bean;
    }


}
