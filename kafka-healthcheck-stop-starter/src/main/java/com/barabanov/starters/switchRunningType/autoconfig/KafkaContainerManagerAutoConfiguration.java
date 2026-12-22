package com.barabanov.starters.switchRunningType.autoconfig;

import com.barabanov.starters.switchRunningType.managers.kafka.IdHolder;
import com.barabanov.starters.switchRunningType.managers.kafka.KafkaContainerHaltingPostProcessor;
import com.barabanov.starters.switchRunningType.managers.kafka.KafkaContainerManager;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;

import java.util.Optional;


/**
 * TODO: описать почему OnClass
 */
@AutoConfiguration(before = SwitchRunningTypeAutoConfiguration.class, after = KafkaAutoConfiguration.class)
@ConditionalOnClass({AbstractMessageListenerContainer.class, KafkaListenerEndpointRegistry.class})
@Conditional(OnListenerRegistryOrOnListenerContainer.class)
@EnableConfigurationProperties(KafkaResourceManagerProperties.class)
public class KafkaContainerManagerAutoConfiguration {


    @Bean
    public static IdHolder<String> kafkaStoppedContainerIdHolder() {
        return new IdHolder<>();
    }

    /**
     * TODO: описать почему методы статические
     */
    @Bean
    public static KafkaContainerHaltingPostProcessor kafkaContainerHaltingPostProcessor(IdHolder<String> kafkaStoppedContainerIdHolder) {
       return new KafkaContainerHaltingPostProcessor(kafkaStoppedContainerIdHolder);
    }


    @Bean
    public KafkaContainerManager kafkaContainerManager(ApplicationContext applicationContext,
                                                       Optional<KafkaListenerEndpointRegistry> kafkaListenerEndpointRegistryOptional,
                                                       KafkaResourceManagerProperties kafkaResourceManagerProperties,
                                                       IdHolder<String> kafkaStoppedContainerIdHolder) {

        return new KafkaContainerManager(applicationContext, kafkaListenerEndpointRegistryOptional,
                kafkaResourceManagerProperties.unstoppableTopicNames(), kafkaStoppedContainerIdHolder);
    }
}
