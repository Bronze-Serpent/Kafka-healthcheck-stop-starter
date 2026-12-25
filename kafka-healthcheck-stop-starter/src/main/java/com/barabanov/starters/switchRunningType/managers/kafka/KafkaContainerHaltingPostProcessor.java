package com.barabanov.starters.switchRunningType.managers.kafka;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.kafka.config.AbstractKafkaListenerContainerFactory;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;


@Slf4j
@RequiredArgsConstructor
public class KafkaContainerHaltingPostProcessor implements BeanPostProcessor {

    private final IdHolder<String> kafkaStoppedContainerIdHolder;
    private final KafkaContainerHelper kafkaContainerHelper;


    @Override
    public Object postProcessAfterInitialization(@NonNull Object bean, @NonNull String beanName) {

        if (bean instanceof AbstractKafkaListenerContainerFactory<?, ?, ?> kafkaListenerContainerFactory) {
            Field containerCustomizerField = ReflectionUtils.findField(AbstractKafkaListenerContainerFactory.class, "containerCustomizer", ContainerCustomizer.class);
            if (containerCustomizerField == null)
                throw new IllegalStateException("Во время конфигурации kafkaListenerContainerFactory не удалось найти поле containerCustomizer у AbstractKafkaListenerContainerFactory");
            ReflectionUtils.makeAccessible(containerCustomizerField);
            ContainerCustomizer<?, ?, AbstractMessageListenerContainer<?, ?>> currentContainerCustomizer = (ContainerCustomizer<?, ?, AbstractMessageListenerContainer<?, ?>>) ReflectionUtils.getField(containerCustomizerField, kafkaListenerContainerFactory);

            kafkaListenerContainerFactory.setContainerCustomizer(container -> {
                if (currentContainerCustomizer != null)
                    currentContainerCustomizer.configure(container);
                this.stopKafkaContainerInitIfNecessary(container);
            });
        }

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
