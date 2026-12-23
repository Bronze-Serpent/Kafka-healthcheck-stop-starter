package com.barabanov.starters.switchRunningType.autoconfig;

import com.barabanov.starters.switchRunningType.HealthClient;
import com.barabanov.starters.switchRunningType.RunningType;
import com.barabanov.starters.switchRunningType.autoconfig.SwitchRunningTypeProperties.HealthEndpointProperties;
import com.barabanov.starters.switchRunningType.managers.ResourceManager;
import com.barabanov.starters.switchRunningType.managers.ServiceManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.SchedulingConfigurer;
import org.springframework.util.ClassUtils;

import java.net.http.HttpClient;
import java.util.List;
import java.util.stream.Collectors;


@Slf4j
@AutoConfiguration(after = TaskSchedulingAutoConfiguration.class)
@ConditionalOnBean(ResourceManager.class)
@EnableConfigurationProperties(SwitchRunningTypeProperties.class)
@EnableScheduling //TODO: описать что enableScheduling отработает в любом случае т.к. она отработает на фазе до REGISTER_BEAN
public class SwitchRunningTypeAutoConfiguration {


    @Bean
    public HealthClient healthClient(SwitchRunningTypeProperties switchRunningTypeProperties) {
        HealthEndpointProperties healthEndpointProperties = switchRunningTypeProperties.healthEndpoint();

        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(healthEndpointProperties.connectionDuration())
                .build();
        return new HealthClient(httpClient, healthEndpointProperties.url(), healthEndpointProperties.readDuration());
    }


    @Bean
    public ServiceManager serviceManager(List<ResourceManager> resourceManagers,
                                         HealthClient healthClient,
                                         SwitchRunningTypeProperties switchRunningTypeProperties) {
        log.info("Зарегистрированы следующие ResourceManager: {}", resourceManagers.stream()
                .map(ClassUtils::getUserClass)
                .map(Class::getSimpleName)
                .collect(Collectors.joining(", ", "{", "}")));

        return new ServiceManager(resourceManagers, healthClient, switchRunningTypeProperties.differentTypeRequestBorder(), RunningType.DETACHED);
    }


    @Bean
    public SchedulingConfigurer switchRunningTypeSchedulingConfigurer(
            ServiceManager serviceManager,
            SwitchRunningTypeProperties properties) {

        return taskRegistrar -> taskRegistrar.addFixedDelayTask(
                () -> {
                    try {
                        log.debug("Начат процесс синхронизации типа работы приложения");
                        RunningType currentAppRunningType = serviceManager.syncApplicationRunningType();
                        log.debug("Процесс синхронизации типа работы приложения завершён. Режим подключения сервиса: {}", currentAppRunningType);
                    } catch (Exception e) {
                        log.error("В процессе синхронизации типа работы приложения произошла ошибка!", e);
                    }
                },
                properties.syncDelayDuration()
        );
    }

}
