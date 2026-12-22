package com.barabanov.starters.switchRunningType.autoconfig;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Set;


@ConfigurationProperties("switch-running-type.kafka")
public record KafkaResourceManagerProperties(
        Set<String> unstoppableTopicNames
) {
}
