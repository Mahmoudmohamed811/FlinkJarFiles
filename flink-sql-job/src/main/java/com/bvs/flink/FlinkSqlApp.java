package com.bvs.flink;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.StatementSet;

public class FlinkSqlApp {
    public static void main(String[] args) throws Exception {
        
        // 1. Initialize the Table Environment
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .build();
        TableEnvironment tEnv = TableEnvironment.create(settings);

        // =============================================================================
        // 2. DEFINE SOURCE TABLE
        // =============================================================================
        tEnv.executeSql(
            "CREATE TABLE EDIT_ACCOUNTS (\n" +
            "    `k_ORGKEY` STRING,\n" +
            "    `before` ROW<ACCOUNTID STRING>,\n" +
            "    `after` ROW<ACCOUNTID STRING>\n" +
            ") WITH (\n" +
            "    'connector' = 'kafka',\n" +
            "    'topic' = 'ACCOUNTS',\n" +
            "    'scan.startup.mode' = 'earliest-offset',\n" +
            "    'properties.bootstrap.servers' = 'virtual-cluster-ip-bootstrap.kafka-test.svc.cluster.local:9292',\n" +
            "    'key.format' = 'avro-confluent',\n" +
            "    'key.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'key.fields-prefix' = 'k_',\n" +
            "    'key.fields' = 'k_ORGKEY;',\n" +
            "    'value.fields-include' = 'EXCEPT_KEY',\n" +
            "    'format' = 'avro-confluent',\n" +
            "    'avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'properties.security.protocol' = 'SSL',\n" +
            "    'properties.ssl.truststore.location' = '/tmp/truststore/ca.p12',\n" +
            "    'properties.ssl.truststore.password' = 'testpassword',\n" +
            "    'properties.ssl.truststore.type' = 'PKCS12'\n" +
            ")"
        );

        // =============================================================================
        // 3. DEFINE SINK TABLES
        // =============================================================================
        
        // Sink 1
        tEnv.executeSql(
            "CREATE TABLE TEST_SINK_ACCOUNTS (\n" +
            "    `ORGKEY` STRING,\n" +
            "    PRIMARY KEY (`ORGKEY`) NOT ENFORCED,\n" +
            "    `acc_id_after` STRING\n" +
            ") WITH (\n" +
            "    'connector' = 'upsert-kafka',\n" +
            "    'topic' = 'TEST_ACCOUNTS_OUTPUT_AVRO',\n" +
            "    'properties.bootstrap.servers' = 'virtual-cluster-ip-bootstrap.kafka-test.svc.cluster.local:9292',\n" +
            "    'key.format' = 'avro-confluent',\n" +
            "    'key.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.format' = 'avro-confluent',\n" +
            "    'value.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.fields-include' = 'EXCEPT_KEY',\n" +
            "    'properties.security.protocol' = 'SSL',\n" +
            "    'properties.ssl.truststore.location' = '/tmp/truststore/ca.p12',\n" +
            "    'properties.ssl.truststore.password' = 'testpassword',\n" +
            "    'properties.ssl.truststore.type' = 'PKCS12'\n" +
            ")"
        );

        // Sink 2
        tEnv.executeSql(
            "CREATE TABLE TEST_SINK_ACCOUNTS2 (\n" +
            "    `ORGKEY` STRING,\n" +
            "    PRIMARY KEY (`ORGKEY`) NOT ENFORCED,\n" +
            "    `acc_id_after` STRING\n" +
            ") WITH (\n" +
            "    'connector' = 'upsert-kafka',\n" +
            "    'topic' = 'TEST_ACCOUNTS_OUTPUT_AVRO2',\n" +
            "    'properties.bootstrap.servers' = 'virtual-cluster-ip-bootstrap.kafka-test.svc.cluster.local:9292',\n" +
            "    'key.format' = 'avro-confluent',\n" +
            "    'key.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.format' = 'avro-confluent',\n" +
            "    'value.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.fields-include' = 'EXCEPT_KEY',\n" +
            "    'properties.security.protocol' = 'SSL',\n" +
            "    'properties.ssl.truststore.location' = '/tmp/truststore/ca.p12',\n" +
            "    'properties.ssl.truststore.password' = 'testpassword',\n" +
            "    'properties.ssl.truststore.type' = 'PKCS12'\n" +
            ")"
        );

        // Sink 3
        tEnv.executeSql(
            "CREATE TABLE TEST_SINK_ACCOUNTS3 (\n" +
            "    `ORGKEY` STRING,\n" +
            "    PRIMARY KEY (`ORGKEY`) NOT ENFORCED,\n" +
            "    `acc_id_after` STRING\n" +
            ") WITH (\n" +
            "    'connector' = 'upsert-kafka',\n" +
            "    'topic' = 'TEST_ACCOUNTS_OUTPUT_AVRO3',\n" +
            "    'properties.bootstrap.servers' = 'virtual-cluster-ip-bootstrap.kafka-test.svc.cluster.local:9292',\n" +
            "    'key.format' = 'avro-confluent',\n" +
            "    'key.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.format' = 'avro-confluent',\n" +
            "    'value.avro-confluent.url' = 'http://apicurioregistry-service.kafka-test.svc.cluster.local:8080/apis/ccompat/v7',\n" +
            "    'value.fields-include' = 'EXCEPT_KEY',\n" +
            "    'properties.security.protocol' = 'SSL',\n" +
            "    'properties.ssl.truststore.location' = '/tmp/truststore/ca.p12',\n" +
            "    'properties.ssl.truststore.password' = 'testpassword',\n" +
            "    'properties.ssl.truststore.type' = 'PKCS12'\n" +
            ")"
        );

        // =============================================================================
        // 4. EXECUTE PIPELINES (Using StatementSet for multiple inserts)
        // =============================================================================
        StatementSet stmtSet = tEnv.createStatementSet();

        // Add Insert 1
        stmtSet.addInsertSql(
            "INSERT INTO TEST_SINK_ACCOUNTS\n" +
            "SELECT k_ORGKEY, after.ACCOUNTID\n" +
            "FROM EDIT_ACCOUNTS"
        );

        // // Add Insert 2
        // stmtSet.addInsertSql(
        //     "INSERT INTO TEST_SINK_ACCOUNTS2\n" +
        //     "SELECT k_ORGKEY, after.ACCOUNTID\n" +
        //     "FROM EDIT_ACCOUNTS"
        // );

        // // Add Insert 3
        // stmtSet.addInsertSql(
        //     "INSERT INTO TEST_SINK_ACCOUNTS3\n" +
        //     "SELECT k_ORGKEY, after.ACCOUNTID\n" +
        //     "FROM EDIT_ACCOUNTS"
        // );

        // Submit all jobs synchronously to the cluster
        
        tEnv.getConfig().getConfiguration().setString("pipeline.name", "Finshape Accounts Pipeline");
        stmtSet.execute();
    }
}