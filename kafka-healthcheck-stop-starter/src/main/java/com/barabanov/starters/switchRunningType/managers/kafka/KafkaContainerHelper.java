package com.barabanov.starters.switchRunningType.managers.kafka;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.TopicPartitionOffset;
import org.springframework.util.CollectionUtils;

import java.util.*;


@RequiredArgsConstructor
public class KafkaContainerHelper {

    private final Set<String> unstoppableTopicNames;


    public boolean isContainerStoppable(MessageListenerContainer kafkaContainer) {

        if (kafkaContainer == null)
            return false;
        if (!CollectionUtils.isEmpty(kafkaContainer.getAssignedPartitions()))
            return Optional.ofNullable(kafkaContainer.getAssignedPartitions())
                    .stream()
                    .flatMap(Collection::stream)
                    .filter(Objects::nonNull)
                    .map(TopicPartition::topic)
                    .noneMatch(unstoppableTopicNames::contains);

        ContainerProperties containerProperties = kafkaContainer.getContainerProperties();

        if (containerProperties.getTopics() != null)
            return Arrays.stream(containerProperties.getTopics())
                    .noneMatch(unstoppableTopicNames::contains);

        if (containerProperties.getTopicPattern() != null)
            return unstoppableTopicNames.stream()
                    .noneMatch(unstoppableTopicName -> containerProperties.getTopicPattern()
                            .matcher(unstoppableTopicName)
                            .matches());

        if (containerProperties.getTopicPartitions() != null)
            return Arrays.stream(containerProperties.getTopicPartitions())
                    .map(TopicPartitionOffset::getTopic)
                    .noneMatch(unstoppableTopicNames::contains);

        return true;
    }

}
