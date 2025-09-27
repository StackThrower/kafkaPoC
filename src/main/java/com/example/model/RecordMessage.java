package com.example.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import javax.validation.constraints.DecimalMin;
import javax.validation.constraints.Email;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import javax.validation.constraints.Size;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public class RecordMessage {

    @NotNull
    private UUID id;

    @NotBlank
    @Size(max = 200)
    private String name;

    @NotBlank
    @Email
    private String email;

    @NotNull
    @DecimalMin("0")
    private BigDecimal amount;

    @NotNull
    private Instant createdAt;

    public RecordMessage() {
    }

    @JsonProperty("id")
    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    @JsonProperty("name")
    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    @JsonProperty("email")
    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    @JsonProperty("amount")
    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    @JsonProperty("createdAt")
    public Instant getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Instant createdAt) {
        this.createdAt = createdAt;
    }

    /**
     * Normalize fields: trim, lowercase email, title-case name
     */
    public void normalize() {
        if (this.name != null) {
            this.name = this.name.trim().replaceAll("\\s+", " ");
            // Simple capitalization: first letter uppercase, rest lowercase
            if (!this.name.isEmpty()) {
                this.name = this.name.substring(0, 1).toUpperCase() + this.name.substring(1).toLowerCase();
            }
        }
        if (this.email != null) {
            this.email = this.email.trim().toLowerCase();
        }
    }
}

