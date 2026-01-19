package org.finan;

import static org.apache.flink.table.api.Expressions.*;
import static org.apache.flink.table.api.Expressions.lit;

import io.confluent.flink.plugin.ConfluentSettings;
import java.time.Duration;
import java.util.Arrays;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.flink.table.api.*;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

/** Main class to demonstrate Flink Table API operations. */
public class FlinkTableApiMain {

  /**
   * The main method to run the Flink Table API example.
   *
   * @param args Command line arguments.
   * @throws Exception if an error occurs during execution.
   */
  public static void main(String[] args) throws Exception {
    log("Hello, Finan!");

    EnvironmentSettings settings = ConfluentSettings.fromResource("/cloud-template.properties");
    TableEnvironment env = TableEnvironment.create(settings);

    env.useCatalog("examples");
    env.useDatabase("marketplace");

    Arrays.stream(env.listTables()).forEach(FlinkTableApiMain::log);

    // Read Customer Stream and Print
    TableResult result =
        env.from("`examples`.`marketplace`.`customers`")
            .select($("customer_id"), $("address"), $("postcode"), $("city"))
            .where($("city").isNotEqual("San Francisco"))
            .execute();
    printAndStop(result);

    // Create a Simple Pipeline
    String freeShippingTableName = "`my-env`.`cluster_0`.`order-qualified-for-free-shipping`";
    env.executeSql(
        "CREATE TABLE IF NOT EXISTS "
            + freeShippingTableName
            + " (\n"
            + "   `order_id` STRING NOT NULL,\n"
            + "   `details` ROW (\n"
            + "          `customer_id` INT NOT NULL,\n"
            + "          `product_id` STRING NOT NULL,\n"
            + "          `price` DOUBLE NOT NULL   \n"
            + "   ) NOT NULL\n"
            + ") DISTRIBUTED INTO 1 BUCKETS WITH (\n"
            + // Buckets set to 1 for local testing
            "   'kafka.retention.time' = '1 h',\n"
            + // Set retention time to 1 hour for testing
            "   'scan.startup.mode' = 'earliest-offset'\n"
            + // Read from the beginning of the topic
            ");");
    String ordersTableName = "`examples`.`marketplace`.`orders`";
    TableResult freeShippingTableDataStream =
        env.from(ordersTableName)
            .where($("price").isGreaterOrEqual(50))
            .select($("order_id"), row($("customer_id"), $("product_id"), $("price")).as("details"))
            .insertInto(freeShippingTableName)
            .execute();
    Thread.sleep(3000);
    freeShippingTableDataStream.getJobClient().orElseThrow().cancel();
    TableResult freeShippingTable = env.from(freeShippingTableName).select($("*")).execute();
    printAndStop(freeShippingTable);

    // Data pipeline for window demonstration
    String ordersForPeriodTableName = "`my-env`.`cluster_0`.`customer-orders-collected-for-period`";
    env.executeSql(
        "CREATE TABLE IF NOT EXISTS "
            + ordersForPeriodTableName
            + " (\n"
            + "   `customer_id` INT NOT NULL,\n"
            + "   `window_start` TIMESTAMP(3) NOT NULL,\n"
            + "   `window_end` TIMESTAMP(3) NOT NULL,\n"
            + "   `period_in_seconds` BIGINT NOT NULL,\n"
            + "   `product_ids` MULTISET<STRING NOT NULL> NOT NULL\n"
            + ") DISTRIBUTED INTO 1 BUCKETS WITH (\n"
            + "   'kafka.retention.time' = '1 h',\n"
            + "   'scan.startup.mode' = 'earliest-offset'\n"
            + ");");
    Duration period = Duration.ofMinutes(1);
    TableResult ordersForWindow =
        env.from("`examples`.`marketplace`.`orders`")
            .window( // Tumbling window of specified period based on rowtime attribute
                Tumble.over(lit(period.toSeconds()).seconds()).on($("$rowtime")).as("window"))
            .groupBy($("customer_id"), $("window"))
            .select(
                $("customer_id"),
                $("window").start(),
                $("window").end(),
                lit(period.toSeconds()).seconds().as("period_in_seconds"),
                $("product_id").collect().as("product_ids"))
            .insertInto(ordersForPeriodTableName)
            .execute();
    Thread.sleep(
        Duration.ofMinutes(3).toMillis()); // Allow some time for data to be collected in the window
    ordersForWindow.getJobClient().orElseThrow().cancel();
    TableResult ordersForPeriodTable = env.from(ordersForPeriodTableName).select($("*")).execute();
    printAndStop(ordersForPeriodTable);

    // Joining
    String orderPlacedAfterClickTableName = "`my-env`.`cluster_0`.`order-placed-after-click`";
    env.executeSql(
        "CREATE TABLE IF NOT EXISTS "
            + orderPlacedAfterClickTableName
            + " (\n"
            + "   `customer_id` INT NOT NULL,\n"
            + "   `clicked_url` VARCHAR(2147483647) NOT NULL,\n"
            + "   `time_of_click` TIMESTAMP_LTZ(3) NOT NULL,\n"
            + "   `purchased_product` VARCHAR(2147483647) NOT NULL,\n"
            + "   `time_of_order` TIMESTAMP_LTZ(3) NOT NULL\n"
            + ") DISTRIBUTED INTO 1 BUCKETS WITH (\n"
            + "   'kafka.retention.time' = '1 h',\n"
            + "   'scan.startup.mode' = 'earliest-offset'\n"
            + ");");
    Table clicks =
        env.from("`examples`.`marketplace`.`clicks`")
            .select($("user_id"), $("url"), $("$rowtime").as("time_of_click"));

    Table orders =
        env.from("`examples`.`marketplace`.`orders`")
            .select($("customer_id"), $("product_id"), $("$rowtime").as("time_of_order"));

    TableResult joinResult = clicks
        .join(orders)
        .where(
            and(
                $("user_id").isEqual($("customer_id")),
                $("time_of_order").isGreaterOrEqual($("time_of_click")),
                $("time_of_order")
                    .isLess(
                        $("time_of_click").plus(lit(Duration.ofMinutes(3).toSeconds()).seconds()))))
        .select(
            $("customer_id"),
            $("url").as("clicked_url"),
            $("time_of_click"),
            $("product_id").as("purchased_product"),
            $("time_of_order"))
        .insertInto(orderPlacedAfterClickTableName)
        .execute();
    Thread.sleep(Duration.ofMinutes(3).toMillis());
    joinResult.getJobClient().orElseThrow().cancel();
    TableResult orderPlacedAfterClickTable =
        env.from(orderPlacedAfterClickTableName).select($("*")).execute();
    printAndStop(orderPlacedAfterClickTable);
  }

  /**
   * Logs a message to the console.
   *
   * @param message The message to log.
   */
  private static void log(Object message) {
    System.out.println(ObjectUtils.toString(message));
  }

  /**
   * Prints up to 10 rows from the TableResult and then cancels the job.
   *
   * @param tableResult The TableResult to read from.
   */
  private static void printAndStop(TableResult tableResult) {
    int maxRows = 10;
    try (CloseableIterator<Row> it = tableResult.collect()) {
      int count = 0;
      while (it.hasNext() && count < maxRows) {
        Row row = it.next();
        log(row);
        count++;
      }
    } catch (Exception e) {
      log(e.getMessage());
    }
    log("Finished reading data.");
    tableResult.getJobClient().orElseThrow().cancel();
  }
}
