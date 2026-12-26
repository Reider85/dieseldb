package diesel.security;

import java.time.LocalDateTime;
import java.util.Objects;
import java.util.UUID;

/**
 * An authenticated account. Immutable value object (prompt4 #30, R3-008 step 1/4).
 * The password is never stored in plaintext — {@code passwordHash} holds the
 * encoded salted hash produced by {@link PasswordHasher}.
 */
public record User(UUID id, String name, String passwordHash, LocalDateTime createdAt) {
    public User {
        id = Objects.requireNonNull(id, "id");
        name = Objects.requireNonNull(name, "name");
        passwordHash = Objects.requireNonNull(passwordHash, "passwordHash");
        createdAt = Objects.requireNonNull(createdAt, "createdAt");
    }

    public UUID getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getPasswordHash() {
        return passwordHash;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    /**
     * True when this account must change its password at the next login
     * (bootstrap admin, prompt4 #31).
     */
    public boolean isMustChangePassword() {
        return PasswordHasher.requiresPasswordChange(passwordHash);
    }

    @Override
    public String toString() {
        return "User{id=" + id + ", name='" + name + "', createdAt=" + createdAt + "}";
    }
}
