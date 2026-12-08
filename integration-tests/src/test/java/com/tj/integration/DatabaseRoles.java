package com.tj.integration;

import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class DatabaseRoles {

    static final String PASSWORD = UUID.randomUUID().toString();
    static final List<String> RUNTIME = List.of("tjtrade_user", "tjtrade_ledger", "tjtrade_matching");

    private DatabaseRoles() {
    }

    static Connection connect(PostgreSQLContainer postgres, String role) throws Exception {
        return DriverManager.getConnection(postgres.getJdbcUrl(), role, PASSWORD);
    }

    static void provision(PostgreSQLContainer postgres, Path root) throws Exception {
        postgres.copyFileToContainer(MountableFile.forHostPath(root.resolve("infra/postgres")), "/opt/tjtrade/postgres");
        var result = postgres.execInContainer("env", "POSTGRES_USER=" + postgres.getUsername(),
                "POSTGRES_DB=" + postgres.getDatabaseName(), "TJTRADE_MIGRATION_PASSWORD=" + PASSWORD,
                "USER_DB_PASSWORD=" + PASSWORD, "LEDGER_DB_PASSWORD=" + PASSWORD, "MATCHING_DB_PASSWORD=" + PASSWORD,
                "sh", "/opt/tjtrade/postgres/init.sh");
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    static void applyGrants(PostgreSQLContainer postgres, Path root) throws Exception {
        try (var connection = connect(postgres, "tjtrade_migration"); var statement = connection.createStatement()) {
            statement.execute(Files.readString(root.resolve("infra/postgres/runtime-grants.sql")));
        }
    }

    static void migrateAll(PostgreSQLContainer postgres, Path root, boolean administrator) throws Exception {
        for (String module : List.of("user-service", "portfolio-ledger-service", "matching-engine-service")) {
            try (var connection = administrator
                    ? DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                    : connect(postgres, "tjtrade_migration");
                 var resources = new DirectoryResourceAccessor(root.resolve(module).resolve("src/main/resources"))) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                    migration.update(new Contexts(), new LabelExpression());
                    migration.validate();
                }
            }
        }
    }
}
