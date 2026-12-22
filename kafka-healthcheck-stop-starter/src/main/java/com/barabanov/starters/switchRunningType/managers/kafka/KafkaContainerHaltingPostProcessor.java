package com.barabanov.starters.switchRunningType.managers.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Arrays;


@Slf4j
@RequiredArgsConstructor
public class KafkaContainerHaltingPostProcessor implements BeanPostProcessor {

    private final IdHolder<String> kafkaStoppedContainerIdHolder;
    private final KafkaContainerHelper kafkaContainerHelper;


    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) {

        if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> kafkaListenerContainerFactory)
            kafkaListenerContainerFactory.setContainerCustomizer((this::stopKafkaContainerInitIfNecessary));

        if (bean instanceof MessageListenerContainer messageListenerContainer)
            stopKafkaContainerInitIfNecessary(messageListenerContainer);

        return bean;
    }


    private void stopKafkaContainerInitIfNecessary(MessageListenerContainer kafkaContainer) {
        if (!kafkaContainerHelper.isContainerStoppable(kafkaContainer))
            return;

        log.info("KafkaContainer с listenerId: {} установлен autoStartup = false", kafkaContainer.getListenerId());
        kafkaContainer.setAutoStartup(false);

        kafkaStoppedContainerIdHolder.add(kafkaContainer.getListenerId());
    }


}
