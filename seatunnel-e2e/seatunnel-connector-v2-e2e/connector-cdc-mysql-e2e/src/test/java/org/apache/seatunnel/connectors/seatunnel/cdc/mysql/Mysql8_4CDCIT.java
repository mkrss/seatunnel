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
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK},
        disabledReason = "Currently SPARK do not support cdc")
public class Mysql8_4CDCIT extends AbstractMysqlCDCITBase {

    public Mysql8_4CDCIT() {
        // Initialize the container
        this.MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_4_13);
        this.inventoryDatabase =
                new UniqueDatabase(
                        MYSQL_CONTAINER, MYSQL_DATABASE, "mysqluser", "mysqlpw", MYSQL_DATABASE);
    }

    @Override
    protected MySqlContainer createMySqlContainer(MySqlVersion version) {
        return new MySqlContainer(version)
                .withConfigurationOverride("docker/server-gtids/my8-4.cnf")
                .withSetupSQL("docker/setup.sql")
                .withNetwork(NETWORK)
                .withNetworkAliases(MYSQL_HOST)
                .withDatabaseName(MYSQL_DATABASE)
                .withUsername(MYSQL_USER_NAME)
                .withPassword(MYSQL_USER_PASSWORD)
                .withLogConsumer(
                        new Slf4jLogConsumer(DockerLoggerFactory.getLogger("mysql-docker-image")));
    }

    @TestTemplate
    public void testTaggedGtidTransaction(TestContainer container) throws Exception {
        int id = 900_000_000 + (int) (System.nanoTime() % 100_000_000);
        try (Connection connection = getMysqlConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC:seatunnel'");
            statement.execute(
                    "INSERT INTO mysql_cdc_e2e_source_table (id, f_varchar) VALUES ("
                            + id
                            + ", 'before-tagged-gtid')");
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC'");
        }

        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql.conf");
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            try (Connection connection = getMysqlConnection();
                                    Statement statement = connection.createStatement();
                                    ResultSet resultSet =
                                            statement.executeQuery(
                                                    "SELECT f_varchar FROM mysql_cdc_e2e_sink_table WHERE id = "
                                                            + id)) {
                                Assertions.assertTrue(resultSet.next());
                                Assertions.assertEquals(
                                        "before-tagged-gtid", resultSet.getString(1));
                            }
                        });

        try (Connection connection = getMysqlConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC:seatunnel'");
            statement.execute(
                    "UPDATE mysql_cdc_e2e_source_table SET f_varchar = 'tagged-gtid' WHERE id = "
                            + id);
            statement.execute("SET SESSION GTID_NEXT = 'AUTOMATIC'");
        }

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            try (Connection connection = getMysqlConnection();
                                    Statement statement = connection.createStatement();
                                    ResultSet resultSet =
                                            statement.executeQuery(
                                                    "SELECT f_varchar FROM mysql_cdc_e2e_sink_table WHERE id = "
                                                            + id)) {
                                Assertions.assertTrue(resultSet.next());
                                Assertions.assertEquals("tagged-gtid", resultSet.getString(1));
                            }
                        });
    }

    private Connection getMysqlConnection() throws Exception {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(), MYSQL_USER_NAME, MYSQL_USER_PASSWORD);
    }
}
