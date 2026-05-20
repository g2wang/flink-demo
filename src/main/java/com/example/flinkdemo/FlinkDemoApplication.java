package com.example.flinkdemo;

import com.example.flinkdemo.service.FlinkEventTimeDemo;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class FlinkDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(FlinkDemoApplication.class, args);
    }

    @Bean
    @ConditionalOnProperty(name = "demo.auto-run", havingValue = "true", matchIfMissing = true)
    CommandLineRunner runDemo(FlinkEventTimeDemo flinkEventTimeDemo) {
        return args -> flinkEventTimeDemo.run();
    }
}
