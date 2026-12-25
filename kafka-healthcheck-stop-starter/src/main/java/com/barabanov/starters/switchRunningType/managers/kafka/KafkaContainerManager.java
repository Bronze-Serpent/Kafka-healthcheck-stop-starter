package com.barabanov.starters.switchRunningType.managers.kafka;

import com.barabanov.starters.switchRunningType.RunningType;
import com.barabanov.starters.switchRunningType.managers.ResourceManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Collection;
import java.util.Optional;


@Slf4j
@RequiredArgsConstructor
public class KafkaContainerManager implements ResourceManager {

    private final ApplicationContext applicationContext;
    private final Optional<KafkaListenerEndpointRegistry> kafkaListenerEndpointRegistryOptional;
    private final KafkaContainerHelper kafkaContainerHelper;
    private final IdHolder<String> kafkaStoppedContainerIdHolder;


    //TODO: контейнеры создаваемые в рантайме будут помечены как  autoSturtup false у SmartLifesycle. Однако Поскольку запускать их будет не DefaultLifecycleProcessor -> пользовтель вручную ывзовет старт. И при DETACHED такие контейнеры нужно отлавливать при следующем синке и останавливать
    @Override
    public void syncRunningType(RunningType targetRunningType) {

        switch (targetRunningType) {
            case CONNECTED -> {
                if (kafkaStoppedContainerIdHolder.isEmpty())
                    return;
                startKafkaContainers();
            }
            case DETACHED -> stopKafkaContainers();
        }
    }


    private void startKafkaContainers() {
        Collection<MessageListenerContainer> allKafkaContainers = kafkaListenerEndpointRegistryOptional.map(KafkaListenerEndpointRegistry::getAllListenerContainers)
                .orElseGet(() -> this.applicationContext.getBeansOfType(MessageListenerContainer.class, true, false)
                        .values());

        for (MessageListenerContainer kafkaContainer : allKafkaContainers) {
            try {
                if (kafkaStoppedContainerIdHolder.contains(kafkaContainer.getListenerId())) {
                    log.warn("Запускается KafkaContainer с listenerId: {}", kafkaContainer.getListenerId());
                    kafkaContainer.start();
                    kafkaStoppedContainerIdHolder.remove(kafkaContainer.getListenerId());
                }
            } catch (Exception e) {
                log.error("При запуске Kafka контейнера произошла ошибка!", e);
            }
        }

    }


    private void stopKafkaContainers() {
        if (kafkaListenerEndpointRegistryOptional.isPresent()) {
            stopKafkaContainers(kafkaListenerEndpointRegistryOptional.get().getAllListenerContainers());
        } else
            stopKafkaContainers(this.applicationContext.getBeansOfType(MessageListenerContainer.class, true, false)
                    .values());
    }


    private void stopKafkaContainers(Collection<MessageListenerContainer> kafkaContainers) {

        for (MessageListenerContainer kafkaContainer : kafkaContainers) {

            try {
                if (kafkaContainer.isRunning() && kafkaContainerHelper.isContainerStoppable(kafkaContainer)) {
                    log.warn("Останавливается KafkaContainer с listenerId: {}", kafkaContainer.getListenerId());
                    kafkaContainer.stop();
                    kafkaStoppedContainerIdHolder.add(kafkaContainer.getListenerId());
                }
            } catch (Exception e) {
                log.error("При остановке Kafka контейнера произошла ошибка!", e);
            }
        }
    }

}
