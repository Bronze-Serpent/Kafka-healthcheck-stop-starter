package com.barabanov.starters.switchRunningType.managers.kafka;

import com.barabanov.starters.switchRunningType.RunningType;
import com.barabanov.starters.switchRunningType.managers.ResourceManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static com.barabanov.starters.switchRunningType.RunningType.CONNECTED;
import static com.barabanov.starters.switchRunningType.RunningType.DETACHED;


@Slf4j
@RequiredArgsConstructor
public class KafkaContainerManager implements ResourceManager {

    private final ApplicationContext applicationContext;
    private final Optional<KafkaListenerEndpointRegistry> kafkaListenerEndpointRegistryOptional;

    private final Set<String> unstoppableTopicNames;
    private final IdHolder<String> kafkaStoppedContainerIdHolder;
    private RunningType currentManagerRunningType;



    @Override
    public void syncRunningType(RunningType targetRunningType) {

        switch (targetRunningType) {
            case CONNECTED -> {
                if (kafkaStoppedContainerIdHolder.isEmpty()) {
                    currentManagerRunningType = CONNECTED;
                    return;
                }
                startKafkaContainers();
                currentManagerRunningType = CONNECTED;
            }
            case DETACHED -> {
                if (currentManagerRunningType == DETACHED)
                    return;
                stopKafkaContainers();
                currentManagerRunningType = DETACHED;
            }
        }
    }


    private void startKafkaContainers() {
        try {
            Collection<MessageListenerContainer> allKafkaContainers = kafkaListenerEndpointRegistryOptional.map(KafkaListenerEndpointRegistry::getAllListenerContainers)
                    .orElseGet(() -> this.applicationContext.getBeansOfType(MessageListenerContainer.class, true, false)
                            .values());

            for (MessageListenerContainer kafkaContainer : allKafkaContainers) {
                if (kafkaStoppedContainerIdHolder.contains(kafkaContainer.getListenerId())) {
                    log.warn("Запускается KafkaContainer с listenerId: {}", kafkaContainer.getListenerId());
                    kafkaContainer.start();
                    kafkaStoppedContainerIdHolder.remove(kafkaContainer.getListenerId());
                }
            }
        } catch (Exception e) {
            log.error("При запуске Kafka контейнеров произошла ошибка!", e);
        }
    }

    private void stopKafkaContainers() {
        try {
            if (kafkaListenerEndpointRegistryOptional.isPresent()) {
                stopKafkaContainers(kafkaListenerEndpointRegistryOptional.get().getAllListenerContainers());
            } else
                stopKafkaContainers(this.applicationContext.getBeansOfType(MessageListenerContainer.class, true, false)
                        .values());
        } catch (Exception e) {
            log.error("При остановке Kafka контейнеров произошла ошибка!", e);
        }
    }

    private void stopKafkaContainers(Collection<MessageListenerContainer> kafkaContainers) {

        for (MessageListenerContainer kafkaContainer : kafkaContainers) {
            if (kafkaContainer == null)
                continue;

            boolean isContainerStoppable = Optional.ofNullable(kafkaContainer.getAssignedPartitions())
                    .stream()
                    .flatMap(Collection::stream)
                    .filter(Objects::nonNull)
                    .map(TopicPartition::topic)
                    .noneMatch(unstoppableTopicNames::contains);

            if (isContainerStoppable && kafkaContainer.isRunning()) {
                log.warn("Останавливается KafkaContainer с listenerId: {}", kafkaContainer.getListenerId());
                kafkaContainer.stop();
                kafkaStoppedContainerIdHolder.add(kafkaContainer.getListenerId());
            }
        }
    }

}
