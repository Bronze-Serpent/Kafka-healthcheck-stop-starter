package com.barabanov.starters.switchRunningType.autoconfig;

import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;


public class OnListenerRegistryOrOnListenerContainer extends AnyNestedCondition {

    public OnListenerRegistryOrOnListenerContainer() {
        super(ConfigurationPhase.REGISTER_BEAN);
    }

    @ConditionalOnBean(KafkaListenerEndpointRegistry.class)
    static class OnKafkaListenerEndpointRegistry {

    }

    @ConditionalOnBean(AbstractMessageListenerContainer.class)
    static class OnKafkaListenerContainer {

    }
}
