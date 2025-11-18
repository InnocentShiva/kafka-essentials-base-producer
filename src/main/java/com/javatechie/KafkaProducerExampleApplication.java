package com.javatechie;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
//        (scanBasePackages = "com.javatechie")
//@ComponentScan("com.javatechie.config")
public class KafkaProducerExampleApplication {

    public static void main(String[] args) {

        SpringApplication.run(KafkaProducerExampleApplication.class, args);
    }

}
