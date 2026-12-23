/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql;

import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.lifecycle.Startables;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "This test validates Zeta checkpoint restore against an InnoDB Cluster.")
public class Mysql84GroupReplicationCDCIT extends TestSuiteBase implements TestResource {

    private static final String DATABASE = "mysql_cdc";
    private static final String SINK_DATABASE = "mysql_cdc_sink";
    private static final String SOURCE_TABLE = "tagged_gtid_source";
    private static final String SINK_TABLE = "tagged_gtid_sink";
    private static final String MYSQL_USER = "mysqluser";
    private static final String MYSQL_PASSWORD = "mysqlpw";
    private static final String ROOT_PASSWORD = "mysqlpw";
    private static final String CONF_FILE = "/mysqlcdc_gr_readonly_tagged_gtid.conf";
    private static final int INITIAL_ROWS = 250;
    private static final Pattern GTID_INTERVAL = Pattern.compile("(\\d+)(?:-(\\d+))?");

    private static final MySqlContainer PRIMARY = createMysqlNode(101, "mysql-gr-1");
    private static final MySqlContainer SECONDARY = createMysqlNode(102, "mysql-gr-2");
    private static final MySqlContainer THIRD = createMysqlNode(103, "mysql-gr-3");
    private static final MySqlContainer SINK = createMysqlNode(104, "mysql-gr-sink");

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

    private static MySqlContainer createMysqlNode(int serverId, String networkAlias) {
        return new MySqlContainer(MySqlVersion.V8_4_13)
                .withConfigurationOverride("docker/server-gtids/my8-4-gr.cnf")
                .withSetupSQL("docker/setup.sql")
                .withDatabaseName(DATABASE)
                .withUsername(MYSQL_USER)
                .withPassword(MYSQL_PASSWORD)
                .withEnv("MYSQL_ROOT_HOST", "%")
                .withCommand("--server-id=" + serverId, "--report-host=" + networkAlias)
                .withNetwork(NETWORK)
                .withNetworkAliases(networkAlias);
    }

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        Startables.deepStart(Stream.of(PRIMARY, SECONDARY, THIRD, SINK)).join();
        configureInstances();
        synchronizeInitialGtidSets();
        configureInnoDbCluster();
        await().atMost(2, TimeUnit.MINUTES).until(this::allClusterMembersOnline);
        initializeTables();
    }

    @AfterAll
    @Override
    public void tearDown() {
        THIRD.close();
        SECONDARY.close();
        PRIMARY.close();
        SINK.close();
    }

    @TestTemplate
    public void testTaggedGtidsOnReadOnlySecondaryAcrossSnapshotAndCheckpointRestore(
            TestContainer container) throws Exception {
        insertInitialRows();
        executeTaggedSql(
                "UPDATE "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " SET value = 'before-cdc' WHERE id = 1");
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        getExecutedGtids(SECONDARY).contains(":seatunnel:")));
        Assertions.assertEquals(1, getReadOnly(SECONDARY));

        long originalJobId = JobIdGenerator.newJobId();
        long restoredJobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> originalFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        CONF_FILE, String.valueOf(originalJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        await().atMost(90, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long count = getSinkRowCount();
                            Assertions.assertTrue(count > 0);
                            Assertions.assertTrue(count < INITIAL_ROWS);
                        });

        executeTaggedSql(
                "UPDATE "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " SET value = 'tagged-during-snapshot' WHERE id = 1");
        executeTaggedSql(
                "INSERT INTO "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " (id, value) VALUES ("
                        + (INITIAL_ROWS + 1)
                        + ", 'inserted-during-snapshot')");

        await().atMost(3, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(INITIAL_ROWS + 1, getSinkRowCount());
                            Assertions.assertEquals("tagged-during-snapshot", getSinkValue(1));
                            Assertions.assertEquals(
                                    "inserted-during-snapshot", getSinkValue(INITIAL_ROWS + 1));
                        });

        promotePrimaryToThird();
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(1, getReadOnly(PRIMARY));
                            Assertions.assertEquals(1, getReadOnly(SECONDARY));
                            Assertions.assertEquals(0, getReadOnly(THIRD));
                        });
        executeTaggedSql(
                THIRD,
                "UPDATE "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " SET value = 'after-primary-switch' WHERE id = 1");
        executeTaggedSql(
                THIRD,
                "INSERT INTO "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " (id, value) VALUES ("
                        + (INITIAL_ROWS + 3)
                        + ", 'inserted-after-primary-switch')");
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(INITIAL_ROWS + 2, getSinkRowCount());
                            Assertions.assertEquals("after-primary-switch", getSinkValue(1));
                            Assertions.assertEquals(
                                    "after-primary-switch", getSourceValue(SECONDARY, 1));
                            Assertions.assertEquals(
                                    "inserted-after-primary-switch",
                                    getSinkValue(INITIAL_ROWS + 3));
                        });

        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(
                                                        String.valueOf(originalJobId))
                                                > 0));

        container.stopJob(String.valueOf(originalJobId));
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(originalJobId))));
        Assertions.assertEquals(0, originalFuture.get(60, TimeUnit.SECONDS).getExitCode());

        executeTaggedSql(
                THIRD,
                "INSERT INTO "
                        + DATABASE
                        + "."
                        + SOURCE_TABLE
                        + " (id, value) VALUES ("
                        + (INITIAL_ROWS + 2)
                        + ", 'inserted-after-checkpoint')");

        CompletableFuture<Container.ExecResult> restoredFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJobWithCheckpoint(
                                        CONF_FILE,
                                        String.valueOf(originalJobId),
                                        String.valueOf(restoredJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        try {
            await().atMost(3, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(INITIAL_ROWS + 3, getSinkRowCount());
                                Assertions.assertEquals(
                                        "inserted-after-checkpoint",
                                        getSinkValue(INITIAL_ROWS + 2));
                            });
        } finally {
            if ("RUNNING".equals(container.getJobStatus(String.valueOf(restoredJobId)))) {
                container.stopJob(String.valueOf(restoredJobId));
            }
        }
        Assertions.assertEquals(0, restoredFuture.get(60, TimeUnit.SECONDS).getExitCode());
    }

    private static void configureInnoDbCluster() throws Exception {
        String script =
                "var cluster = dba.createCluster('seatunnelTestCluster', {multiPrimary: false});"
                        + "cluster.addInstance('root:"
                        + ROOT_PASSWORD
                        + "@mysql-gr-2:3306', {recoveryMethod: 'incremental'});"
                        + "cluster.addInstance('root:"
                        + ROOT_PASSWORD
                        + "@mysql-gr-3:3306', {recoveryMethod: 'incremental'});"
                        + "print(cluster.status({extended: 1}));";
        Container.ExecResult result =
                PRIMARY.execInContainer(
                        "env",
                        "LC_ALL=C",
                        "mysqlsh",
                        "--js",
                        "--uri",
                        "root:" + ROOT_PASSWORD + "@mysql-gr-1:3306",
                        "--execute",
                        script);
        Assertions.assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static void promotePrimaryToThird() throws Exception {
        String script =
                "var cluster = dba.getCluster('seatunnelTestCluster');"
                        + "cluster.setPrimaryInstance('mysql-gr-3:3306');"
                        + "print(cluster.status({extended: 1}));";
        Container.ExecResult result =
                PRIMARY.execInContainer(
                        "env",
                        "LC_ALL=C",
                        "mysqlsh",
                        "--js",
                        "--uri",
                        "root:" + ROOT_PASSWORD + "@mysql-gr-1:3306",
                        "--execute",
                        script);
        Assertions.assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static void configureInstances() throws Exception {
        String script =
                "dba.configureInstance();"
                        + "shell.connect('root@mysql-gr-2:3306', '"
                        + ROOT_PASSWORD
                        + "'); dba.configureInstance();"
                        + "shell.connect('root@mysql-gr-3:3306', '"
                        + ROOT_PASSWORD
                        + "'); dba.configureInstance();";
        Container.ExecResult result =
                PRIMARY.execInContainer(
                        "env",
                        "LC_ALL=C",
                        "mysqlsh",
                        "--js",
                        "--uri",
                        "root:" + ROOT_PASSWORD + "@mysql-gr-1:3306",
                        "--execute",
                        script);
        Assertions.assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static void synchronizeInitialGtidSets() throws Exception {
        // Match the independently bootstrapped containers so AdminAPI can use incremental recovery.
        Map<MySqlContainer, Map<String, String>> memberGtids = new LinkedHashMap<>();
        for (MySqlContainer member : Arrays.asList(PRIMARY, SECONDARY, THIRD)) {
            Map<String, String> gtids = new LinkedHashMap<>();
            try (Connection connection = getRootConnection(member);
                    Statement statement = connection.createStatement();
                    ResultSet resultSet =
                            statement.executeQuery(
                                    "SELECT @@GLOBAL.server_uuid, @@GLOBAL.gtid_executed")) {
                Assertions.assertTrue(resultSet.next());
                gtids.put(resultSet.getString(1), resultSet.getString(2));
            }
            memberGtids.put(member, gtids);
        }

        for (MySqlContainer target : memberGtids.keySet()) {
            try (Connection connection = getRootConnection(target);
                    Statement statement = connection.createStatement()) {
                for (Map.Entry<MySqlContainer, Map<String, String>> source :
                        memberGtids.entrySet()) {
                    if (target == source.getKey()) {
                        continue;
                    }
                    for (Map.Entry<String, String> uuidSet : source.getValue().entrySet()) {
                        for (String interval : uuidSet.getValue().split(",")) {
                            String[] parts = interval.split(":", 2);
                            if (parts.length != 2 || !uuidSet.getKey().equals(parts[0])) {
                                continue;
                            }
                            for (String range : parts[1].split(":")) {
                                Matcher matcher = GTID_INTERVAL.matcher(range);
                                Assertions.assertTrue(
                                        matcher.matches(), "Unexpected GTID interval: " + range);
                                long first = Long.parseLong(matcher.group(1));
                                long last =
                                        matcher.group(2) == null
                                                ? first
                                                : Long.parseLong(matcher.group(2));
                                for (long gno = first; gno <= last; gno++) {
                                    statement.execute(
                                            "SET SESSION GTID_NEXT = '"
                                                    + uuidSet.getKey()
                                                    + ":"
                                                    + gno
                                                    + "'");
                                    statement.execute("BEGIN");
                                    statement.execute("COMMIT");
                                }
                            }
                        }
                    }
                }
                statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC'");
            }
        }
    }

    private boolean allClusterMembersOnline() {
        try (Connection connection = getConnection(PRIMARY);
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT COUNT(*) FROM performance_schema.replication_group_members "
                                        + "WHERE MEMBER_STATE = 'ONLINE'")) {
            return resultSet.next() && resultSet.getInt(1) == 3;
        } catch (Exception e) {
            return false;
        }
    }

    private void initializeTables() throws Exception {
        try (Connection connection = getConnection(PRIMARY);
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE IF NOT EXISTS "
                            + DATABASE
                            + "."
                            + SOURCE_TABLE
                            + " (id INT PRIMARY KEY, value VARCHAR(128) NOT NULL) ENGINE=InnoDB");
            statement.execute("TRUNCATE TABLE " + DATABASE + "." + SOURCE_TABLE);
        }
        try (Connection connection = getConnection(SINK);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS " + SINK_DATABASE);
            statement.execute(
                    "CREATE TABLE IF NOT EXISTS "
                            + SINK_DATABASE
                            + "."
                            + SINK_TABLE
                            + " (id INT PRIMARY KEY, value VARCHAR(128) NOT NULL) ENGINE=InnoDB");
            statement.execute("TRUNCATE TABLE " + SINK_DATABASE + "." + SINK_TABLE);
        }
    }

    private void insertInitialRows() throws Exception {
        try (Connection connection = getConnection(PRIMARY);
                PreparedStatement statement =
                        connection.prepareStatement(
                                "INSERT INTO "
                                        + DATABASE
                                        + "."
                                        + SOURCE_TABLE
                                        + " (id, value) VALUES (?, ?)")) {
            connection.setAutoCommit(false);
            for (int id = 1; id <= INITIAL_ROWS; id++) {
                statement.setInt(1, id);
                statement.setString(2, "value-" + id);
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
        }
    }

    private void executeTaggedSql(String sql) throws Exception {
        executeTaggedSql(PRIMARY, sql);
    }

    private void executeTaggedSql(MySqlContainer container, String sql) throws Exception {
        try (Connection connection = getRootConnection(container);
                Statement statement = connection.createStatement()) {
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC:seatunnel'");
            statement.execute(sql);
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC'");
        }
    }

    private String getExecutedGtids(MySqlContainer container) throws Exception {
        try (Connection connection = getRootConnection(container);
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SELECT @@GLOBAL.gtid_executed")) {
            Assertions.assertTrue(resultSet.next());
            return resultSet.getString(1);
        }
    }

    private int getReadOnly(MySqlContainer container) throws Exception {
        try (Connection connection = getRootConnection(container);
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SELECT @@GLOBAL.read_only")) {
            Assertions.assertTrue(resultSet.next());
            return resultSet.getInt(1);
        }
    }

    private long getSinkRowCount() throws Exception {
        try (Connection connection = getConnection(SINK);
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT COUNT(*) FROM " + SINK_DATABASE + "." + SINK_TABLE)) {
            Assertions.assertTrue(resultSet.next());
            return resultSet.getLong(1);
        }
    }

    private String getSinkValue(int id) throws Exception {
        try (Connection connection = getConnection(SINK);
                PreparedStatement statement =
                        connection.prepareStatement(
                                "SELECT value FROM "
                                        + SINK_DATABASE
                                        + "."
                                        + SINK_TABLE
                                        + " WHERE id = ?")) {
            statement.setInt(1, id);
            try (ResultSet resultSet = statement.executeQuery()) {
                Assertions.assertTrue(resultSet.next());
                return resultSet.getString(1);
            }
        }
    }

    private String getSourceValue(MySqlContainer container, int id) throws Exception {
        try (Connection connection = getRootConnection(container);
                PreparedStatement statement =
                        connection.prepareStatement(
                                "SELECT value FROM "
                                        + DATABASE
                                        + "."
                                        + SOURCE_TABLE
                                        + " WHERE id = ?")) {
            statement.setInt(1, id);
            try (ResultSet resultSet = statement.executeQuery()) {
                Assertions.assertTrue(resultSet.next());
                return resultSet.getString(1);
            }
        }
    }

    private Connection getConnection(MySqlContainer container) throws Exception {
        return DriverManager.getConnection(container.getJdbcUrl(), MYSQL_USER, MYSQL_PASSWORD);
    }

    private static Connection getRootConnection(MySqlContainer container) throws Exception {
        return DriverManager.getConnection(container.getJdbcUrl(), "root", ROOT_PASSWORD);
    }
}
