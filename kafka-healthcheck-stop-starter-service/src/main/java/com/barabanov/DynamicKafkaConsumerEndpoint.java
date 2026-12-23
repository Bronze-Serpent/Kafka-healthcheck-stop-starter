package com.barabanov;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.MethodKafkaListenerEndpoint;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.messaging.handler.annotation.support.DefaultMessageHandlerMethodFactory;
import org.springframework.util.ReflectionUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.lang.reflect.Method;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;


@Slf4j
@RestController
@RequestMapping("/service")
@RequiredArgsConstructor
public class DynamicKafkaConsumerEndpoint {

    private final GenericApplicationContext context;
    private final ConsumerFactory<String, Object> consumerFactory;
    private final KafkaListenerContainerFactory kafkaListenerContainerFactory;
    private final KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;


    @PostMapping("/registy-bean-kafka-consumer")
    public void registrySpringManagedKafkaConsumer() {
        log.info("Создаём слушателя moped");
        ContainerProperties containerProps = new ContainerProperties("MOPED_TOPIC");

        // Задаём дефолтный тип десериализации для этого контейнера
        Properties overrides = new Properties();
        overrides.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, Moped.class.getName());
        containerProps.setKafkaConsumerProperties(overrides);
        containerProps.setMessageListener((MessageListener<String, Moped>) record -> log.info("Приковылял мопед фирмы: {}", record.value().brand()));


        // Регистрируем как полноценный Spring-бин в runtime
        String beanName = "moped-container-" + UUID.randomUUID().toString().substring(4);
        context.registerBean(
                beanName,
                ConcurrentMessageListenerContainer.class,
                () -> {
                    var container = new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
                    container.setBeanName(beanName);
                    return container;
                }
        );

        // Достаём бин и запускаем (после старта контекста SmartLifecycle сам не стартует)
        ConcurrentMessageListenerContainer<?, ?> container =
                context.getBean(beanName, ConcurrentMessageListenerContainer.class);
        container.start();
    }


    @PostMapping("/registry-kafka-consumer")
    public void registryKafkaRegistryManagedKafkaConsumer() {
        MethodKafkaListenerEndpoint<String, Boat> kafkaListenerEndpoint = new MethodKafkaListenerEndpoint<>();
        kafkaListenerEndpoint.setId("boat-container-" + UUID.randomUUID().toString().substring(4));

        kafkaListenerEndpoint.setMessageHandlerMethodFactory(new DefaultMessageHandlerMethodFactory());
        //TODO: в данном случае бесполезная настройка. Она не отработает  (но проверить это, убрав в стартере переопределение)
        kafkaListenerEndpoint.setAutoStartup(true);
        kafkaListenerEndpoint.setTopics("BOAT_TOPIC");

        kafkaListenerEndpoint.setBean((MessageListener<Object, Boat>) record -> log.info("Приплыла лодка типа: {}", record.value().type()));
        Method onMessageMethod = ReflectionUtils.findMethod(MessageListener.class, "onMessage", Object.class);
        kafkaListenerEndpoint.setMethod(Objects.requireNonNull(onMessageMethod));

        Properties endPoindProperties = new Properties();
        endPoindProperties.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, Boat.class.getName());
        kafkaListenerEndpoint.setConsumerProperties(endPoindProperties);

        //TODO: описать разницу между startimmidiatly в registrerContainer, autoStartup у @Bean контейнеров и у кафка контейнеров и у фабрики в настройках
        kafkaListenerEndpointRegistry.registerListenerContainer(kafkaListenerEndpoint, kafkaListenerContainerFactory, true);
    }
}
