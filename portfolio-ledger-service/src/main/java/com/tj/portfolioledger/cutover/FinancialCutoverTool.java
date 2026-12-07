package com.tj.portfolioledger.cutover;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;

public final class FinancialCutoverTool {

    private FinancialCutoverTool() {
    }

    public static void main(String[] args) {
        try {
            run(args, System.getenv());
            System.out.println("Financial preparation files are ready.");
        } catch (IllegalArgumentException exception) {
            System.err.println(exception.getMessage());
            System.exit(1);
        } catch (SQLException exception) {
            System.err.println("Financial cutover database operation failed; SQL state: " + exception.getSQLState());
            System.exit(1);
        } catch (Exception exception) {
            System.err.println("Financial preparation failed. Check output path permissions and required files.");
            System.exit(1);
        }
    }

    public static void run(String[] args, Map<String, String> environment) throws Exception {
        if (args.length < 2 || !java.util.List.of("report", "plan", "demo").contains(args[0])
                || (args[0].equals("plan") ? args.length != 3 : args.length != 2)) {
            throw new IllegalArgumentException("Usage: report <new-directory> | plan <decisions.csv> <new-directory> | demo <new-directory>");
        }

        Path output = Path.of(args[args.length - 1]).toAbsolutePath().normalize();
        if (Files.exists(output)) {
            throw new IllegalArgumentException("Use a new output directory to preserve previous reports");
        }

        String url = required(environment, "TJTRADE_CUTOVER_URL");
        if (!url.startsWith("jdbc:postgresql://")) {
            throw new IllegalArgumentException("TJTRADE_CUTOVER_URL must explicitly identify PostgreSQL");
        }
        String user = required(environment, "TJTRADE_CUTOVER_USER");
        String password = required(environment, "TJTRADE_CUTOVER_PASSWORD");
        var files = new FinancialCutoverFiles();
        var reconciliation = new FinancialReconciliation();

        try (var connection = DriverManager.getConnection(url, user, password)) {
            if (args[0].equals("demo")) {
                new FinancialDemoSeeder().seed(connection, required(environment, "TJTRADE_DEMO_PASSWORD"));
            }

            var snapshot = new FinancialSnapshotReader().read(connection);
            if (args[0].equals("plan")) {
                var plan = reconciliation.plan(snapshot, files.decisions(Path.of(args[1])));
                Files.createDirectories(output);
                files.plan(output, snapshot, plan);
            } else {
                Files.createDirectories(output);
                files.report(output, snapshot);
                if (args[0].equals("demo")) {
                    Path decisions = output.resolve("demo-decisions.csv");
                    files.demoDecisions(decisions, snapshot);
                    Path planDirectory = Files.createDirectory(output.resolve("plan"));
                    files.plan(planDirectory, snapshot, reconciliation.plan(snapshot, files.decisions(decisions)));
                }
            }
        }
    }

    private static String required(Map<String, String> environment, String name) {
        String value = environment.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required; no database endpoint or credentials are inferred");
        }

        return value;
    }
}
