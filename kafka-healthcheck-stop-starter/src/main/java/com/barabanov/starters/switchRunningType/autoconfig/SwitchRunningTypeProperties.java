package com.barabanov.starters.switchRunningType.autoconfig;

import com.barabanov.starters.switchRunningType.RunningType;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.net.URI;
import java.time.Duration;


@ConfigurationProperties("switch-running-type")
public record SwitchRunningTypeProperties(
        @DefaultValue("3") Integer differentTypeRequestBorder,
        @DefaultValue("DETACHED") RunningType initRunningType,
        HealthEndpointProperties healthEndpoint
) {

    public SwitchRunningTypeProperties {
        if (healthEndpoint == null)
            throw new IllegalArgumentException("Параметр 'switch-running-type.health-endpoint' не должен быть null");
    }


    public record HealthEndpointProperties(
            URI url,
            @DefaultValue("PT3S") Duration connectionDuration,
            @DefaultValue("PT3S") Duration readDuration
    ) {
        public HealthEndpointProperties {
            if (url == null)
                throw new IllegalArgumentException("Параметр 'switch-running-type.health-endpoint.url' не должен быть null");
        }
    }

}
