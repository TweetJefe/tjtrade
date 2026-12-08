package com.tj.portfolioledger.service;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
public class SettlementConfiguration {

    @Bean
    Clock settlementClock() {
        return Clock.systemUTC();
    }
}
