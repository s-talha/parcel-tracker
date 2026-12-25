package dev.parcel.order;

import dev.parcel.common.ShipmentCreated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {
    public record NewOrder(@NotBlank @Email String customerEmail, @NotBlank String destination,
                           Instant expectedDeliveryAt) {}

    private final OrderService orders;

    public OrderController(OrderService orders) {
        this.orders = orders;
    }

    @PostMapping("/orders")
    @ResponseStatus(HttpStatus.CREATED)
    public ShipmentCreated create(@Valid @RequestBody NewOrder body) {
        return orders.create(body.customerEmail(), body.destination(), body.expectedDeliveryAt());
    }
}
