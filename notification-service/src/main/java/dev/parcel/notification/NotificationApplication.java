package dev.parcel.notification;

import java.util.Map;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {"dev.parcel.common", "dev.parcel.notification"})
@EnableScheduling
public class NotificationApplication {
    /** Each service has its own config file, so several can share one classpath in tests. */
    public static final String CONFIG_NAME = "notification-service";

    public static SpringApplication application() {
        var app = new SpringApplication(NotificationApplication.class);
        app.setDefaultProperties(Map.of("spring.config.name", CONFIG_NAME));
        return app;
    }

    public static void main(String[] args) {
        application().run(args);
    }
}
