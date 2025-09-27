package com.example;

// This placeholder file intentionally contains no package declaration to avoid
// a package/path mismatch when Maven compiles sources from the `src` directory.
// The real application entry point is located at `src/com/example/Main.java`.

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableKafka
@EnableScheduling
public class Main {
    public static void main(String[] args) {
        SpringApplication.run(Main.class, args);
    }
}
