package com.barabanov.starters.switchRunningType.autoconfig;

import com.barabanov.starters.switchRunningType.managers.kafka.IdHolder;
import com.barabanov.starters.switchRunningType.managers.kafka.KafkaContainerHaltingPostProcessor;
import com.barabanov.starters.switchRunningType.managers.kafka.KafkaContainerHelper;
import com.barabanov.starters.switchRunningType.managers.kafka.KafkaContainerManager;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Role;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

import java.util.Collections;
import java.util.Optional;
import java.util.Set;

/**
 * TODO: описать почему OnClass
 * TODO: добавить readMe, где описать общую логику работы, привести пример минимальной конфигурации стартера, рассказать о том что внутри используется шедулер и важно помнить про количество задач в шедулере.
 * TODO: И потом отдельно описать менеджер для управления kafka, пример его минимальной конфигурации, рассказать о поддерживаемых типах конфигурацией kafkaContainer, о том что поддерживается кастомайзер, о топиках которые можно добавить в исключения
 */
@ConditionalOnBooleanProperty(prefix = "switch-running-type.kafka", name = "enabled")
@AutoConfiguration(before = SwitchRunningTypeAutoConfiguration.class, after = KafkaAutoConfiguration.class)
@ConditionalOnClass({AbstractMessageListenerContainer.class, KafkaListenerEndpointRegistry.class})
@Conditional(OnListenerRegistryOrOnListenerContainer.class)
public class KafkaContainerManagerAutoConfiguration {


    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    @Bean
    public static IdHolder<String> kafkaStoppedContainerIdHolder() {
        return new IdHolder<>();
    }


    //TODO: описать инфраструктурные бины
    @Role(BeanDefinition.ROLE_INFRASTRUCTURE)
    @Bean
    public static KafkaContainerHelper kafkaContainerHelper(Environment environment) {
        Set<String> unstoppableTopicNames = Binder.get(environment).bind("switch-running-type.kafka.unstoppable-topic-names", Bindable.setOf(String.class))
                .orElseGet(Collections::emptySet);

        return new KafkaContainerHelper(unstoppableTopicNames);
    }

    /**
     * TODO: описать почему методы статические
     */
    @Bean
    public static KafkaContainerHaltingPostProcessor kafkaContainerHaltingPostProcessor(IdHolder<String> kafkaStoppedContainerIdHolder, KafkaContainerHelper kafkaContainerHelper) {


        return new KafkaContainerHaltingPostProcessor(kafkaStoppedContainerIdHolder, kafkaContainerHelper);
    }


    @Bean
    public KafkaContainerManager kafkaContainerManager(ApplicationContext applicationContext,
                                                       Optional<KafkaListenerEndpointRegistry> kafkaListenerEndpointRegistryOptional,
                                                       KafkaContainerHelper kafkaContainerHelper,
                                                       IdHolder<String> kafkaStoppedContainerIdHolder) {

        return new KafkaContainerManager(applicationContext, kafkaListenerEndpointRegistryOptional,
                kafkaContainerHelper, kafkaStoppedContainerIdHolder);
    }
}
